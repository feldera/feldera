//! A numeric interval is a multiplication in validated VALUES. Calcite
//! plans each row separately, then shares equal inputs of the UNION ALL.
use super::super::{
    graph,
    interval::numeric,
    literal::{Cell, CellText},
    source::DeclarationTokens,
    without_parentheses,
};
use crate::{Failure, unsupported};
use feldera_sql_rel_model::{
    TypeId,
    expression_objects::ObjectPosition,
    input_producers::RelationForm,
    literals::LiteralValue,
    program::Program,
    relation_properties::Properties,
    source::Origin,
    types::{SqlType, TypeKind},
};
use sqlparser_064::ast::Values;
use std::collections::HashMap;

pub(super) fn bind(
    program: &mut Program,
    values: &Values,
    tokens: &DeclarationTokens<'_>,
    cells: &[Vec<&Cell>],
    target: TypeId,
    projection: Option<&str>,
) -> Result<u32, Failure> {
    let output_name = projection.unwrap_or("EXPR$0");
    let field = if cells.len() == 1 {
        output_name
    } else {
        "EXPR$0"
    };
    let mut row = graph::insert_row(program, field, target);
    let optimize = program.context.options.language.optimization_level >= 2;
    // Merging the SELECT above a VALUES table interns its equal inputs even at
    // level zero. A standalone unreduced VALUES keeps independent row relations.
    let share_inputs = optimize || projection.is_some();
    let mut inputs = Vec::with_capacity(cells.len());
    let mut seen = HashMap::new();
    let mut union = UnionInput {
        field,
        row,
        target,
        share_inputs,
        zero: None,
    };
    for (source, fields) in values.rows.iter().zip(cells) {
        let [cell] = fields.as_slice() else {
            return Err(unsupported("expected one interval per VALUES row"));
        };
        let plan = IntervalRow::new(program, cell, target)?;
        let key = (
            plan.ty,
            &cell.value,
            plan.projected(),
            plan.constructor.then(|| cell.text.render(false)),
        );
        if let Some((id, from_numeric)) = seen.get_mut(&key) {
            // A CAST of a quoted literal already exists when constant folding
            // interns an equivalent numeric product. Preserve that CAST's site.
            if plan.requires_cast && !plan.numeric && *from_numeric {
                let root = program.expressions.relation_uses[*id as usize].roots[0];
                program.expressions.expressions[root.0 as usize].position =
                    ObjectPosition::Present {
                        position: tokens.row_operand(source)?,
                        internal: None,
                    };
                *from_numeric = false;
            }
            inputs.push(*id);
            continue;
        }
        let id = plan.append(program, tokens, source, &mut union)?;
        if share_inputs {
            seen.insert(key, (id, plan.numeric));
        }
        inputs.push(id);
    }
    if let [only] = inputs.as_slice() {
        return Ok(*only);
    }
    // When every UNION input supplies the same literal, Calcite pushes the
    // outer constant projection to each arm and shares that projection too.
    if optimize
        && projection.is_some()
        && let [first, rest @ ..] = inputs.as_slice()
        && rest.iter().all(|id| id == first)
        && matches!(
            program.properties.relations[*first as usize].fields,
            Properties::Values { .. }
        )
    {
        let source_row = program.producers.relations[*first as usize].row;
        let roots = program.expressions.relation_uses[*first as usize]
            .roots
            .clone();
        row = graph::insert_row(program, output_name, target);
        let input = graph::ConstantInput::new(program, *first, source_row);
        inputs.fill(input.project(program, row, roots));
    }
    graph::append_set(program, RelationForm::LogicalUnion, true, row, inputs)
}

struct UnionInput<'a> {
    field: &'a str,
    row: TypeId,
    target: TypeId,
    share_inputs: bool,
    zero: Option<graph::ConstantInput>,
}

struct IntervalRow<'a> {
    cell: &'a Cell,
    ty: TypeId,
    numeric: bool,
    constructor: bool,
    requires_cast: bool,
}

impl<'a> IntervalRow<'a> {
    fn new(program: &mut Program, cell: &'a Cell, target: TypeId) -> Result<Self, Failure> {
        let target_type = program.table.type_table.types[target.0 as usize].clone();
        let is_null = matches!(cell.value, LiteralValue::Null {});
        if !is_null && !matches!(cell.kind, TypeKind::Interval { .. }) {
            return Err(unsupported("expected an interval in VALUES"));
        }
        let mut ty = if is_null {
            target
        } else {
            graph::insert_type(
                &mut program.table.type_table,
                SqlType {
                    kind: cell.kind.clone(),
                    nullable: false,
                    origin: Origin::Absent {},
                },
            )
        };
        let numeric = matches!(cell.text, CellText::NumericInterval(_));
        let constructor = numeric && !numeric::folds(program, cell);
        if numeric && !constructor && !target_type.nullable {
            // At level two the reducer can fold a WEEK-to-DAY (or QUARTER-to-MONTH)
            // cast without changing the magnitude stored by the interval literal.
            let mut storage_kind = cell.kind.clone();
            if let TypeKind::Interval { start, .. } = &mut storage_kind {
                *start = start.storage_field();
            }
            if storage_kind == target_type.kind {
                ty = target;
            }
        }
        // A quoted literal can keep its own required row type in a nullable UNION.
        // A numeric constructor acquires the UNION type before it is evaluated.
        let requires_cast = !is_null && ty != target && (numeric || cell.kind != target_type.kind);
        Ok(Self {
            cell,
            ty,
            numeric,
            constructor,
            requires_cast,
        })
    }

    fn projected(&self) -> bool {
        self.requires_cast || self.constructor
    }

    fn append(
        &self,
        program: &mut Program,
        tokens: &DeclarationTokens<'_>,
        source: &sqlparser_064::ast::Parens<Vec<crate::Expr>>,
        union: &mut UnionInput<'_>,
    ) -> Result<u32, Failure> {
        if self.projected() {
            let position = tokens.row_operand(source)?;
            let mut expression = if self.constructor {
                let crate::Expr::Interval(interval) = without_parentheses(&source[0]).0 else {
                    return Err(unsupported("expected a numeric interval constructor"));
                };
                numeric::constructor(program, interval, self.ty, tokens, position.clone())?
            } else {
                graph::append_literal(program, self.ty, self.cell.value.clone())
            };
            if self.requires_cast {
                let position = ObjectPosition::Present {
                    position,
                    internal: self.numeric.then_some(false),
                };
                expression = graph::append_calcite_call(
                    program,
                    "SqlStdOperatorTable.CAST",
                    vec![expression],
                    union.target,
                    position,
                );
            }
            let input = match union.zero {
                Some(input) => input,
                None => {
                    let input = graph::ConstantInput::singleton(program)?;
                    if union.share_inputs {
                        union.zero = Some(input);
                    }
                    input
                }
            };
            Ok(input.project(program, union.row, vec![expression]))
        } else {
            let literal = graph::append_literal(program, self.ty, self.cell.value.clone());
            let literal_row = graph::insert_row(program, union.field, self.ty);
            graph::append_values(program, literal_row, 1, vec![literal])
        }
    }
}
