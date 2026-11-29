//! Type literal VALUES rows and bind standalone VALUES queries.
mod intervals;
use super::{
    BoundQuery, QueryText,
    graph::{append_literal, append_values, insert_type},
    literal::{Cell, CellText},
    literal_type::widen,
};
use crate::{Failure, unsupported};
use feldera_sql_rel_model::{
    TypeId,
    catalog::Name,
    literals::{DecimalRounding, LiteralValue},
    program::Program,
    relation_metadata::Hint,
    source::Origin,
    types::{SqlType, TypeKind},
};
use sqlparser_064::ast::Values;
use std::{borrow::Cow, collections::HashSet};

pub(super) fn render<T>(
    rows: &[Vec<T>],
    quoted: bool,
    cell_text: impl Fn(&T) -> Cow<'_, str>,
) -> String {
    let constructor = if quoted { "ROW" } else { "" };
    let rows = rows
        .iter()
        .map(|row| {
            let fields = row.iter().map(&cell_text).collect::<Vec<_>>();
            format!("{constructor}({})", fields.join(", "))
        })
        .collect::<Vec<_>>();
    format!("VALUES {}", rows.join(",\n"))
}

pub(super) fn query(
    program: &mut Program,
    values: &Values,
    tokens: &super::DeclarationTokens,
) -> Result<BoundQuery, Failure> {
    let rows = parse_rows(values)?;
    let cells = rows
        .iter()
        .map(|row| row.iter().collect())
        .collect::<Vec<_>>();
    let input = column_types(program, &cells)?;
    let (body, fields) = prepare(program, values, tokens, &cells, input, None)?;
    let relation = body.append(program)?;
    let text = |quoted| render(&rows, quoted, |cell| cell.text.render(quoted));
    Ok(BoundQuery {
        projection_history: Default::default(),
        warnings: Vec::new(),
        kind: "VALUES",
        fields,
        relation,
        text: QueryText {
            pretty: text(true),
            diagnostic: text(false),
        },
    })
}

pub(super) enum PreparedRows {
    Literals(Box<LiteralRows>),
    Relation(u32),
}

impl PreparedRows {
    pub(super) fn append(self, program: &mut Program) -> Result<u32, Failure> {
        match self {
            Self::Literals(rows) => rows.append(program),
            Self::Relation(root) => Ok(root),
        }
    }

    pub(super) fn into_literals(self) -> Result<LiteralRows, Failure> {
        match self {
            Self::Literals(rows) => Ok(*rows),
            Self::Relation(_) => Err(unsupported("set operation with projected VALUES rows")),
        }
    }
}

pub(super) fn prepare(
    program: &mut Program,
    values: &Values,
    tokens: &super::DeclarationTokens<'_>,
    cells: &[Vec<&Cell>],
    input: Vec<(Name, TypeId)>,
    projection: Option<&[(usize, Name)]>,
) -> Result<(PreparedRows, Vec<(Name, TypeId)>), Failure> {
    if cells
        .iter()
        .flatten()
        .any(|cell| matches!(cell.text, CellText::NumericInterval(_)))
    {
        let [(name, ty)] = input.as_slice() else {
            return Err(unsupported(
                "expected one interval in each projected VALUES row",
            ));
        };
        let output = match projection {
            None => name.clone(),
            Some([(0, name)]) => name.clone(),
            Some(_) => return Err(unsupported("expected a single projected interval")),
        };
        let field = projection.map(|_| output.name.as_str());
        let relation = intervals::bind(program, values, tokens, cells, *ty, field)?;
        return Ok((PreparedRows::Relation(relation), vec![(output, *ty)]));
    }
    let fold_projection = program.context.options.language.optimization_level >= 2;
    let (rows, fields) = bind_rows(
        program,
        cells,
        input,
        projection.filter(|_| fold_projection),
    )?;
    Ok((PreparedRows::Literals(Box::new(rows)), fields))
}

pub(super) fn parse_rows(values: &Values) -> Result<Vec<Vec<Cell>>, Failure> {
    let rows = values
        .rows
        .iter()
        .map(|row| {
            row.iter()
                .map(|expr| match super::without_parentheses(expr).0 {
                    crate::Expr::Interval(interval) => super::interval::values_literal(interval),
                    _ => Cell::parse(expr),
                })
                .collect::<Result<Vec<_>, _>>()
        })
        .collect::<Result<Vec<_>, _>>()?;
    if rows.iter().flatten().any(Cell::needs_non_bmp_wrapper) {
        return Err(unsupported(
            "VALUES contains a literal that requires a runtime constructor",
        ));
    }
    Ok(rows)
}

pub(super) fn bind_literals(program: &mut Program, rows: &[Vec<&Cell>]) -> Result<u32, Failure> {
    let fields = column_types(program, rows)?;
    let (rows, _) = bind_rows(program, rows, fields, None)?;
    rows.append(program)
}

pub(super) fn column_types(
    program: &mut Program,
    rows: &[Vec<&Cell>],
) -> Result<Vec<(Name, TypeId)>, Failure> {
    let width = rows.first().map_or(0, Vec::len);
    if width == 0 || rows.iter().any(|row| row.len() != width) {
        return Err(unsupported("VALUES rows must have the same positive width"));
    }
    let mut columns = Vec::with_capacity(width);
    for i in 0..width {
        let mut kind = TypeKind::Null {};
        let mut nullable = false;
        for row in rows {
            let cell = &row[i];
            nullable |= matches!(cell.value, LiteralValue::Null {});
            widen(&mut kind, &cell.kind)?;
        }
        let ty = insert_type(
            &mut program.table.type_table,
            SqlType {
                kind,
                nullable,
                origin: Origin::Absent {},
            },
        );
        columns.push((
            Name {
                name: format!("EXPR${i}"),
                quoted: true,
            },
            ty,
        ));
    }
    Ok(columns)
}

/// Keep the expression identities of repeated reads while comparing the
/// actual typed literals when the optimizer checks for equal VALUES inputs.
pub(super) struct LiteralRows {
    pub row: TypeId,
    width: usize,
    literals: Vec<(TypeId, LiteralValue)>,
    cells: Vec<usize>,
    pub alias: Option<Hint>,
    projection: Option<ColumnProjection>,
    pub folded_projection: Option<FoldedProjection>,
}

struct ColumnProjection {
    row: TypeId,
    columns: Vec<usize>,
}

/// Calcite interns identical projects before folding them into VALUES.
/// SELECT aliases do not participate in that comparison.
#[derive(PartialEq)]
pub(super) struct FoldedProjection {
    pub qualifier: String,
    pub fields: Vec<(Name, TypeId)>,
    pub cells: Vec<(TypeKind, LiteralValue)>,
    pub columns: Vec<usize>,
}

impl LiteralRows {
    pub fn project(&mut self, row: TypeId, columns: Vec<usize>) {
        if columns.len() != self.width || columns.iter().copied().ne(0..self.width) {
            self.projection = Some(ColumnProjection { row, columns });
        }
    }

    pub fn output_row(&self) -> TypeId {
        self.projection.as_ref().map_or(self.row, |p| p.row)
    }

    pub fn same_set_operand(&self, other: &Self, intern_projects: bool) -> bool {
        if let Some(left) = &self.folded_projection
            && Some(left) == other.folded_projection.as_ref()
        {
            return true;
        }
        let same_projection = match (&self.projection, &other.projection) {
            (None, None) => true,
            (Some(left), Some(right)) => intern_projects && left.columns == right.columns,
            _ => false,
        };
        same_projection && self.same_input(other)
    }

    pub fn shares_values_with(&self, other: &Self, merged: bool) -> bool {
        // In a binary set, two unreduced projects have independent VALUES.
        // Merging a chain interns the common VALUES below both projects.
        (merged || self.projection.is_none() || other.projection.is_none())
            && self.same_input(other)
    }

    fn same_input(&self, other: &Self) -> bool {
        self.row == other.row
            && self.alias.as_ref().map(|h| &h.list) == other.alias.as_ref().map(|h| &h.list)
            && self
                .cells
                .iter()
                .map(|&i| &self.literals[i])
                .eq(other.cells.iter().map(|&i| &other.literals[i]))
    }

    /// Subtracting the left operand from itself preserves its physical
    /// output type, even if that operand was a projection.
    pub fn clear(&mut self) {
        if let Some(project) = self.projection.take() {
            self.width = project.columns.len();
            self.row = project.row;
        }
        self.alias = None;
        self.cells.clear();
        self.literals.clear();
    }

    /// RelBuilder folds the simplified DISTINCT union of literal relations.
    /// Retain the first tuple for each typed value, in input order.
    pub fn append_distinct_union(
        program: &mut Program,
        row: TypeId,
        inputs: &[Self],
    ) -> Result<u32, Failure> {
        let mut seen = HashSet::new();
        let mut roots = Vec::new();
        for input in inputs {
            for tuple in input.cells.chunks_exact(input.width) {
                let values = tuple
                    .iter()
                    .map(|&i| &input.literals[i])
                    .collect::<Vec<_>>();
                if seen.insert(values) {
                    roots.extend(tuple.iter().map(|&i| {
                        let (ty, value) = &input.literals[i];
                        append_literal(program, *ty, value.clone())
                    }));
                }
            }
        }
        append_values(program, row, seen.len() as u32, roots)
    }

    pub fn unique(&self) -> bool {
        let mut seen = HashSet::new();
        self.cells.chunks_exact(self.width).all(|row| {
            let fields: Vec<_> = match &self.projection {
                Some(p) => p
                    .columns
                    .iter()
                    .map(|&col| &self.literals[row[col]].1)
                    .collect(),
                None => row.iter().map(|&i| &self.literals[i].1).collect(),
            };
            seen.insert(fields)
        })
    }

    pub fn append(self, program: &mut Program) -> Result<u32, Failure> {
        self.append_with_input(program, None).map(|(_, root)| root)
    }

    /// Return the VALUES relation and the root above it. Two set operands
    /// can project different columns of a single shared VALUES relation.
    pub fn append_with_input(
        self,
        program: &mut Program,
        shared: Option<u32>,
    ) -> Result<(u32, u32), Failure> {
        use super::graph::{ProjectInput, ProjectValue, append_project_on};
        let input = if let Some(id) = shared {
            id
        } else {
            let tuples = (self.cells.len() / self.width) as u32;
            let ids = self
                .literals
                .into_iter()
                .map(|(ty, value)| append_literal(program, ty, value))
                .collect::<Vec<_>>();
            let roots = self.cells.into_iter().map(|i| ids[i]).collect();
            let id = append_values(program, self.row, tuples, roots)?;
            if let Some(alias) = self.alias {
                program.properties.relations[id as usize]
                    .metadata
                    .hints
                    .push(alias);
            }
            id
        };
        let Some(projection) = self.projection else {
            return Ok((input, input));
        };
        let TypeKind::Row { fields, .. } =
            &program.table.type_table.types[self.row.0 as usize].kind
        else {
            unreachable!("VALUES rows have a row type")
        };
        let values = projection
            .columns
            .iter()
            .map(|&col| {
                ProjectValue::Column(ProjectInput {
                    field: col as u32,
                    ty: fields[col].ty,
                })
            })
            .collect::<Vec<_>>();
        Ok((
            input,
            append_project_on(program, input, self.row, projection.row, &values),
        ))
    }
}

/// Reduce a projection over literal rows after inferring all input columns.
/// An unselected CAST can affect coercion of the selected literals.
pub(super) fn bind_rows(
    program: &mut Program,
    rows: &[Vec<&Cell>],
    input: Vec<(Name, TypeId)>,
    projection: Option<&[(usize, Name)]>,
) -> Result<(LiteralRows, Vec<(Name, TypeId)>), Failure> {
    let projected = projection.is_some();
    let (ordinals, fields): (Vec<_>, Vec<_>) = match projection {
        Some(columns) => columns
            .iter()
            .map(|(i, name)| (*i, (name.clone(), input[*i].1)))
            .unzip(),
        None => ((0..input.len()).collect(), input.clone()),
    };
    let row = super::projected_row(program, &fields);
    // A CAST or scalar call makes Calcite convert VALUES rows to projects before
    // reducing them back to literals. All cells inherit their column's
    // common type, including bare NULL and fields in other columns.
    let has_expression = rows
        .iter()
        .flatten()
        .any(|cell| matches!(cell.text, CellText::Cast { .. } | CellText::FoldedCall(_)));
    let mut selected = vec![false; input.len()];
    for &index in &ordinals {
        selected[index] = true;
    }
    let mut roots = Vec::new();
    let mut literals = Vec::new();
    for cells in rows {
        let mut row_roots = Vec::with_capacity(input.len());
        for (i, (cell, (_, column_type))) in cells.iter().zip(&input).enumerate() {
            let (ty, value) = coerce(program, cell, *column_type, has_expression, projected)?;
            row_roots.push(selected[i].then(|| {
                let id = literals.len();
                literals.push((ty, value));
                id
            }));
        }
        roots.extend(
            ordinals
                .iter()
                .map(|&index| row_roots[index].expect("selected column")),
        );
    }
    Ok((
        LiteralRows {
            row,
            width: fields.len(),
            literals,
            cells: roots,
            alias: None,
            projection: None,
            folded_projection: None,
        },
        fields,
    ))
}

fn coerce(
    program: &mut Program,
    cell: &Cell,
    column_type: TypeId,
    use_column_type: bool,
    projected: bool,
) -> Result<(TypeId, LiteralValue), Failure> {
    let is_null = matches!(cell.value, LiteralValue::Null {});
    let kind = if use_column_type
        || is_null && projected
        || matches!(
            cell.kind,
            TypeKind::Integer { .. } | TypeKind::Decimal { .. }
        ) {
        &program.table.type_table.types[column_type.0 as usize].kind
    } else {
        &cell.kind
    };
    if !is_null
        && matches!(kind, TypeKind::Integer { signed: false, .. })
        && matches!(cell.kind, TypeKind::Integer { signed: true, .. })
    {
        return Err(unsupported(
            "signed VALUES literal requires a projected unsigned cast",
        ));
    }
    let value = if let TypeKind::Decimal { scale, .. } = kind
        && !is_null
    {
        let decimal = cell
            .value
            .as_exact_decimal()
            .ok_or_else(|| unsupported("non-numeric decimal VALUES element"))?;
        LiteralValue::Decimal {
            value: decimal
                .at_sql_scale(*scale, DecimalRounding::HalfUp)
                .ok_or_else(|| unsupported("decimal VALUES element exceeds its common type"))?,
        }
    } else {
        cell.value.clone()
    };
    let ty = SqlType {
        kind: kind.clone(),
        nullable: is_null,
        origin: Origin::Absent {},
    };
    let ty = insert_type(&mut program.table.type_table, ty);
    Ok((ty, value))
}
