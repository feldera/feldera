//! Bind collection lengths to a nullable or required INTEGER.
use super::{
    ConstantFolding, ConstantOperand, ConstantScope, array, constant_operand, graph,
    source::{DeclarationTokens, SqlDisplay},
};
use crate::{Expr, Failure, unsupported};
use feldera_sql_rel_model::{
    TypeId, TypeTable,
    expression_objects::ObjectPosition,
    literals::LiteralValue,
    operators::CollectionLength,
    program::Program,
    relation_metadata::Coordinates,
    type_name::{Spelling, format_type},
    types::{SqlType, TypeKind},
};

pub(super) fn result_type(
    function: CollectionLength,
    types: &TypeTable,
    input: TypeId,
    tokens: &DeclarationTokens,
    position: &Coordinates,
) -> Result<SqlType, Failure> {
    let ty = &types.types[input.0 as usize];
    if let Some((result, _)) = function.signature(ty) {
        return Ok(result);
    }
    if function == CollectionLength::CARDINALITY && matches!(ty.kind, TypeKind::Multiset { .. }) {
        return Err(unsupported("MULTISET cardinality"));
    }
    let name = function.name;
    let operand = format_type(types, input, Spelling::Signature).map_err(unsupported)?;
    let signatures = if function == CollectionLength::CARDINALITY {
        "'CARDINALITY(<MULTISET>)'\n'CARDINALITY(<ARRAY>)'\n'CARDINALITY(<MAP>)'".into()
    } else {
        format!("'{name}(<ARRAY>)'")
    };
    Err(tokens.compilation_error(position.clone(), format!("Cannot apply '{name}' to arguments of type '{name}(<{operand}>)'. Supported form(s): {signatures}")))
}

pub(super) fn over_column(
    function: CollectionLength,
    types: &mut TypeTable,
    (column, pretty, diagnostic): (graph::ProjectInput, String, String),
    tokens: &DeclarationTokens,
    position: Coordinates,
) -> Result<(graph::ProjectValue, String, String), Failure> {
    let result = result_type(function, types, column.ty, tokens, &position)?;
    let display = SqlDisplay::collection_length(function, &pretty, &diagnostic);
    Ok((
        graph::ProjectValue::Call {
            registry: crate::frel::CALCITE,
            key: function.key,
            arguments: vec![graph::TableOperand::Column(column)],
            ty: graph::insert_type(types, result),
            position: ObjectPosition::user(position),
        },
        display.pretty,
        display.diagnostic,
    ))
}

pub(super) fn bind(
    program: &mut Program,
    scope: &ConstantScope<'_>,
    function: CollectionLength,
    args: &[&Expr],
    position: Coordinates,
    batch: ConstantFolding<'_>,
) -> Result<ConstantOperand, Failure> {
    let arg = array::unary_argument(function.name, args, scope.tokens, &position)?;
    let checkpoint = graph::ExpressionCheckpoint::new(program);
    let empty = array::empty_cast::bind(program, scope.aliases, arg, scope.tokens)?;
    let is_empty = empty.is_some();
    let input = match empty {
        Some(input) => input,
        None => constant_operand(program, scope, arg, batch)?,
    };
    let types = &program.table.type_table;
    let result = result_type(function, types, input.ty, scope.tokens, &position)?;
    let ty = &types.types[input.ty.0 as usize];
    let value = if matches!(batch, ConstantFolding::Enabled(_)) {
        let graph = &program.expressions;
        if graph
            .literal(input.root)
            .is_some_and(|lit| matches!(lit.value, LiteralValue::Null {}))
        {
            Some(LiteralValue::Null {})
        } else if is_empty {
            Some(LiteralValue::Integer { value: "0".into() })
        } else if let Some((_, args)) = graph.scalar_call(input.root)
            && array::is_constant_collection(program, input.root)
        {
            // Constant MAP constructors already contain one pair per distinct key.
            let count = if matches!(ty.kind, TypeKind::Map { .. }) {
                args.len() / 2
            } else {
                args.len()
            };
            Some(LiteralValue::Integer {
                value: count.to_string(),
            })
        } else {
            None
        }
    } else {
        None
    };
    let ty = graph::insert_type(&mut program.table.type_table, result);
    let folded = value.is_some();
    let root = if let Some(value) = value {
        checkpoint.restore(program);
        graph::append_literal(program, ty, value)
    } else {
        graph::append_calcite_call(
            program,
            function.key,
            vec![input.root],
            ty,
            ObjectPosition::user(position),
        )
    };
    let display =
        SqlDisplay::collection_length(function, &input.display.pretty, &input.display.diagnostic);
    Ok(ConstantOperand {
        root,
        ty,
        folded,
        reduction_changed: folded || input.reduction_changed,
        display,
    })
}
