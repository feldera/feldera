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
        rewritten_project: false,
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
    Literals(LiteralRows),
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
            Self::Literals(rows) => Ok(rows),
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
        let relation = intervals::bind(program, values, tokens, cells, *ty)?;
        return Ok((PreparedRows::Relation(relation), vec![(output, *ty)]));
    }
    let (rows, fields) = bind_rows(program, cells, input, projection)?;
    Ok((PreparedRows::Literals(rows), fields))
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
}

impl LiteralRows {
    pub fn same_rows(&self, other: &Self) -> bool {
        self.row == other.row
            && self
                .cells
                .iter()
                .map(|&i| &self.literals[i])
                .eq(other.cells.iter().map(|&i| &other.literals[i]))
    }

    pub fn unique(&self) -> bool {
        let mut seen = HashSet::new();
        self.cells
            .chunks_exact(self.width)
            .all(|row| seen.insert(row.iter().map(|&i| &self.literals[i].1).collect::<Vec<_>>()))
    }

    pub fn append(self, program: &mut Program) -> Result<u32, Failure> {
        let tuples = (self.cells.len() / self.width) as u32;
        let ids = self
            .literals
            .into_iter()
            .map(|(ty, value)| append_literal(program, ty, value))
            .collect::<Vec<_>>();
        let roots = self.cells.into_iter().map(|i| ids[i]).collect();
        append_values(program, self.row, tuples, roots)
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
    // A CAST makes Calcite convert VALUES rows to projections before
    // reducing them back to literals. All cells inherit their column's
    // common type, including bare NULL and fields in other columns.
    let has_cast = rows
        .iter()
        .flatten()
        .any(|cell| matches!(cell.text, CellText::Cast { .. }));
    let mut selected = vec![false; input.len()];
    for &index in &ordinals {
        selected[index] = true;
    }
    let mut roots = Vec::new();
    let mut literals = Vec::new();
    for cells in rows {
        let mut row_roots = Vec::with_capacity(input.len());
        for (i, (cell, (_, column_type))) in cells.iter().zip(&input).enumerate() {
            let (ty, value) = coerce(program, cell, *column_type, has_cast, projected)?;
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
