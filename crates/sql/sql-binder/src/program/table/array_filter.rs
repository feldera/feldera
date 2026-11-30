//! ARRAY_FILTER binds the predicate in a scope containing the array element.
use super::{
    ColumnReferences, DeclarationTokens, Expr, Failure, Program, ProjectValue, TableColumn,
    TableOperand, bind_operand, identifier, unsupported,
};
use feldera_sql_rel_model::{
    expression_objects::ObjectPosition, relation_metadata::Coordinates, types::TypeKind,
};

pub(super) fn bind(
    program: &mut Program,
    args: &[&Expr],
    outer: ColumnReferences<'_>,
    tokens: &DeclarationTokens<'_>,
    position: Coordinates,
) -> Result<(ProjectValue, String, String), Failure> {
    let &[array, Expr::Lambda(lambda)] = args else {
        return Err(unsupported(
            "expected an array and an element predicate for ARRAY_FILTER",
        ));
    };
    let [parameter] = lambda.params.as_ref() else {
        return Err(unsupported("expected one array element parameter"));
    };
    if parameter.data_type.is_some() {
        return Err(unsupported("explicit ARRAY_FILTER parameter type"));
    }
    let (array, pretty, diagnostic) = bind_operand(program, array, outer, tokens)?.expression;
    let ty = array.ty();
    let TypeKind::Array { element, .. } = program.table.type_table.types[ty.0 as usize].kind else {
        return Err(unsupported("expected an ARRAY_FILTER array operand"));
    };
    let (name, spelling) = identifier(&parameter.name);
    let column = TableColumn {
        name: name.clone(),
        ty: element,
    };
    let local = ColumnReferences::validated(std::slice::from_ref(&column), "");
    // Calcite's ReduceExpressionsRule treats a lambda body as opaque.
    let level = std::mem::replace(&mut program.context.options.language.optimization_level, 0);
    let predicate = bind_operand(program, &lambda.body, local, tokens);
    program.context.options.language.optimization_level = level;
    let (body, body_sql, body_diagnostic) = predicate?.expression;
    if !matches!(
        program.table.type_table.types[body.ty().0 as usize].kind,
        TypeKind::Boolean {}
    ) {
        return Err(unsupported("ARRAY_FILTER requires a Boolean predicate"));
    }
    Ok((
        ProjectValue::Call {
            registry: crate::frel::FELDERA,
            key: feldera_sql_rel_model::operators::ARRAY_FILTER_KEY,
            arguments: vec![
                array.into(),
                TableOperand::Lambda {
                    parameter: name.name,
                    element,
                    body: Box::new(body),
                },
            ],
            ty,
            position: ObjectPosition::user(position),
        },
        format!("ARRAY_FILTER({pretty}, {} -> {body_sql})", spelling.quoted),
        format!(
            "ARRAY_FILTER({diagnostic}, {} -> {body_diagnostic})",
            spelling.diagnostic
        ),
    ))
}
