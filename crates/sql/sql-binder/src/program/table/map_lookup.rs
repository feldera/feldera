//! Bind map membership over an input row, including literal maps and search keys.

use super::{ColumnReferences, ProjectValue, ProjectionExpression};
use crate::{
    ColumnScope, Expr, Failure,
    frel::CALCITE,
    program::{
        ConstantFolding, ConstantScope, array, batch_fold_fails, constant_operand,
        graph::{ExpressionCheckpoint, insert_type},
        literal, map_lookup,
        source::{DeclarationTokens, SqlDisplay},
    },
};
use feldera_sql_rel_model::{
    expression_objects::ObjectPosition, operators::MapLookup, program::Program,
    relation_metadata::Coordinates,
};

/// Bind once without reduction when a sibling's evaluation could restore the call.
pub(super) fn projection(
    program: &mut Program,
    args: [&Expr; 2],
    references: ColumnReferences,
    tokens: &DeclarationTokens<'_>,
    position: Coordinates,
) -> Result<ProjectionExpression, Failure> {
    let columns = ColumnScope::constant(tokens.sql);
    let scope = ConstantScope {
        columns: &columns,
        tokens,
        aliases: &Default::default(),
        array_context: array::Context::MapLookup,
    };
    let inputs = args.map(|expr| references.bind(expr).ok());
    let bind = |program: &mut Program, batch| -> Result<_, Failure> {
        if inputs.iter().all(Option::is_none) {
            let checkpoint = ExpressionCheckpoint::new(program);
            let call = map_lookup::bind(program, &scope, &args, position.clone(), batch)?;
            return Ok((
                checkpoint.close(program, call.root)?,
                call.display,
                call.reduction_changed,
            ));
        }
        let mut operand = |index: usize| {
            if let Some((column, pretty, diagnostic)) = &inputs[index] {
                let mut display = SqlDisplay::atom(pretty.clone());
                display.diagnostic.clone_from(diagnostic);
                return Ok((ProjectValue::Column(*column), display, false));
            }
            let checkpoint = ExpressionCheckpoint::new(program);
            let closed = constant_operand(program, &scope, args[index], batch)?;
            Ok::<_, Failure>((
                checkpoint.close(program, closed.root)?,
                closed.display,
                closed.reduction_changed,
            ))
        };
        let (map, key) = if literal::is_null_literal(args[0]) {
            let key = operand(1)?;
            let ty = map_lookup::inferred_null_map(&mut program.table.type_table, key.0.ty());
            (
                (
                    ProjectValue::Null(ty),
                    SqlDisplay::atom("NULL".into()),
                    false,
                ),
                key,
            )
        } else {
            (operand(0)?, operand(1)?)
        };
        let types = &mut program.table.type_table;
        let lookup = map_lookup::signature(types, map.0.ty(), key.0.ty(), tokens, &position)?;
        let wrapped = args.iter().copied().any(literal::has_supplementary_string);
        let display = map_lookup::display(
            (&map.1.pretty, &map.1.diagnostic),
            (&key.1.pretty, &key.1.diagnostic),
            wrapped,
        );
        let call = ProjectValue::Call {
            registry: CALCITE,
            key: MapLookup::KEY,
            arguments: vec![map.0.into(), key.0.into()],
            ty: insert_type(types, lookup.result),
            position: ObjectPosition::user(position.clone()),
        };
        Ok((call, display, map.2 || key.2))
    };
    let optimize = program.context.options.language.optimization_level >= 2;
    let failed =
        std::cell::Cell::new(optimize && args.iter().any(|expr| batch_fold_fails(expr, &columns)));
    let checkpoint = ExpressionCheckpoint::new(program);
    let (value, display, reduced) = if optimize && !failed.get() {
        let evaluated = bind(program, ConstantFolding::Enabled(&failed));
        if failed.get() {
            checkpoint.restore(program);
            bind(program, ConstantFolding::Disabled)?
        } else {
            evaluated?
        }
    } else {
        bind(program, ConstantFolding::Disabled)?
    };
    let before_evaluation = if reduced {
        Some(bind(program, ConstantFolding::Disabled)?.0)
    } else {
        None
    };
    Ok(ProjectionExpression {
        reduced,
        before_evaluation,
        evaluation_failed: failed.get(),
        expression: (value, display.pretty, display.diagnostic),
    })
}
