//! A numeric interval is a multiplication in validated VALUES. Calcite
//! plans each row separately, then shares equal inputs of the UNION ALL.
use super::super::{graph, literal::Cell, source::DeclarationTokens};
use crate::{Failure, unsupported};
use feldera_sql_rel_model::{
    TypeId,
    expression_objects::ObjectPosition,
    input_producers::RelationForm,
    literals::LiteralValue,
    operators::OperatorObject,
    program::Program,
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
) -> Result<u32, Failure> {
    let row = graph::insert_row(program, "EXPR$0", target);
    let mut inputs = Vec::with_capacity(cells.len());
    let mut seen = HashMap::new();
    let mut zero = None;
    for (source, fields) in values.rows.iter().zip(cells) {
        let [cell] = fields.as_slice() else {
            return Err(unsupported("expected one interval per VALUES row"));
        };
        let is_null = matches!(cell.value, LiteralValue::Null {});
        if !is_null && !matches!(cell.kind, TypeKind::Interval { .. }) {
            return Err(unsupported("expected an interval in VALUES"));
        }
        let ty = if is_null {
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
        let key = (ty, cell.value.clone());
        let relation = match seen.get(&key) {
            Some(&id) => id,
            None => {
                let literal = graph::append_literal(program, ty, cell.value.clone());
                let id = if ty == target {
                    graph::append_values(program, row, 1, vec![literal])?
                } else {
                    let expression = graph::append_constant_call(
                        program,
                        OperatorObject::Builtin {
                            registry: crate::frel::CALCITE.into(),
                            registry_version: "1".into(),
                            key: "SqlStdOperatorTable.CAST".into(),
                        },
                        vec![literal],
                        target,
                        ObjectPosition::user(tokens.row_operand(source)?),
                    );
                    let input = match zero {
                        Some(input) => input,
                        None => {
                            let input = graph::ConstantInput::singleton(program)?;
                            zero = Some(input);
                            input
                        }
                    };
                    input.project(program, row, vec![expression])
                };
                seen.insert(key, id);
                id
            }
        };
        inputs.push(relation);
    }
    match inputs.as_slice() {
        [only] => Ok(*only),
        _ => graph::append_set(program, RelationForm::LogicalUnion, true, row, inputs),
    }
}
