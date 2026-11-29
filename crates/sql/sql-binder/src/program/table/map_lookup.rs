//! Bind map membership over a table and retain each operand's pre-reduction value.

use super::{ColumnReferences, ProjectValue, ProjectionExpression, bind_field, closed};
use crate::{
    Expr, Failure,
    frel::CALCITE,
    program::{array, graph::insert_type, literal, map_lookup, source::DeclarationTokens},
};
use feldera_sql_rel_model::{
    expression_objects::ObjectPosition, operators::MapLookup, program::Program,
    relation_metadata::Coordinates,
};

pub(super) fn projection(
    program: &mut Program,
    expr: &Expr,
    args: [&Expr; 2],
    references: ColumnReferences,
    tokens: &DeclarationTokens<'_>,
    position: Coordinates,
    ordinal: usize,
) -> Result<ProjectionExpression, Failure> {
    let [map_expr, key_expr] = args;
    if args.iter().all(|arg| closed::is_closed(arg)) {
        return closed::projection(program, expr, tokens, array::Context::MapLookup);
    }
    let mut operand = |expr: &Expr| {
        if closed::is_closed(expr) {
            return closed::projection(program, expr, tokens, array::Context::MapLookup);
        }
        let field = bind_field(program, expr, None, references, tokens, ordinal)?;
        Ok(ProjectionExpression {
            reduced: field.reduced,
            before_evaluation: field.before_evaluation,
            evaluation_failed: field.evaluation_failed,
            expression: (field.value, field.pretty, field.diagnostic),
        })
    };
    let (map, key) = if literal::is_null_literal(map_expr) {
        let key = operand(key_expr)?;
        let ty =
            map_lookup::inferred_null_map(&mut program.table.type_table, key.expression.0.ty());
        (
            ProjectionExpression {
                reduced: false,
                before_evaluation: None,
                evaluation_failed: false,
                expression: (ProjectValue::Null(ty), "NULL".into(), "NULL".into()),
            },
            key,
        )
    } else {
        (operand(map_expr)?, operand(key_expr)?)
    };
    let (map_value, map_pretty, map_diagnostic) = map.expression;
    let (key_value, key_pretty, key_diagnostic) = key.expression;
    let types = &mut program.table.type_table;
    let lookup = map_lookup::signature(types, map_value.ty(), key_value.ty(), tokens, &position)?;
    let ty = insert_type(types, lookup.result);
    let wrapped = args.iter().copied().any(literal::has_supplementary_string);
    let display = map_lookup::display(
        (&map_pretty, &map_diagnostic),
        (&key_pretty, &key_diagnostic),
        wrapped,
    );
    let call = |map: ProjectValue, key: ProjectValue| ProjectValue::Call {
        registry: CALCITE,
        key: MapLookup::KEY,
        arguments: vec![map.into(), key.into()],
        ty,
        position: ObjectPosition::user(position.clone()),
    };
    let original =
        (map.before_evaluation.is_some() || key.before_evaluation.is_some()).then(|| {
            call(
                map.before_evaluation.unwrap_or_else(|| map_value.clone()),
                key.before_evaluation.unwrap_or_else(|| key_value.clone()),
            )
        });
    Ok(ProjectionExpression {
        reduced: map.reduced || key.reduced,
        before_evaluation: original,
        evaluation_failed: map.evaluation_failed || key.evaluation_failed,
        expression: (
            call(map_value, key_value),
            display.pretty,
            display.diagnostic,
        ),
    })
}
