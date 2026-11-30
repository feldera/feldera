//! A cast gives ARRAY() its element type. Keep both Rex calls and their source ranges.
use super::super::{
    ConstantOperand, graph,
    source::{DeclarationTokens, SqlDisplay},
    table, without_parentheses,
};
use crate::{DataType, Expr, Failure, scalar_args};
use feldera_sql_rel_model::{
    expression_objects::ObjectPosition,
    operators::OperatorObject,
    program::Program,
    source::Origin,
    types::{Cardinality, SqlType, TypeKind},
};
use sqlparser_064::{
    ast::{ArrayElemTypeDef, CastKind, Spanned},
    keywords::Keyword,
};

pub(in crate::program) fn bind(
    program: &mut Program,
    aliases: &table::Aliases,
    expr: &Expr,
    tokens: &DeclarationTokens<'_>,
) -> Result<Option<ConstantOperand>, Failure> {
    let (cast, outer) = without_parentheses(expr);
    let Expr::Cast {
        kind: CastKind::Cast,
        expr: operand,
        data_type: DataType::Array(ArrayElemTypeDef::Qualified(element, None)),
        format: None,
    } = cast
    else {
        return Ok(None);
    };
    let (operand, inner) = without_parentheses(operand);
    let Expr::Function(function) = operand else {
        return Ok(None);
    };
    if !crate::local_name(&function.name).is_ok_and(|name| name.value.eq_ignore_ascii_case("ARRAY"))
        || !scalar_args(function)?.1.is_empty()
    {
        return Ok(None);
    }
    let types = &mut program.table.type_table;
    let (component, spelling) = table::declare_type(
        types,
        aliases,
        element,
        false,
        feldera_sql_rel_model::ValidationLimits::default().depth,
    )?;
    let name = function.name.span();
    let cast_name = tokens.prefix_keyword(name, &[Keyword::CAST])?;
    if matches!(types.types[component.0 as usize].kind, TypeKind::Uuid {}) {
        return Err(tokens.compilation_error(
            tokens.call_position(cast_name, outer)?,
            "Cast function cannot convert value of type UNKNOWN NOT NULL ARRAY NOT NULL to type UUID ARRAY NOT NULL".into(),
        ));
    }
    let array = |element| SqlType {
        kind: TypeKind::Array {
            element,
            cardinality: Cardinality::Unbounded,
        },
        nullable: false,
        origin: Origin::Absent {},
    };
    let ty = graph::insert_type(types, array(component));
    let unknown = graph::insert_type(
        types,
        SqlType {
            kind: TypeKind::Unknown {},
            nullable: false,
            origin: Origin::Absent {},
        },
    );
    let untyped = graph::insert_type(types, array(unknown));
    let input = graph::append_constant_call(
        program,
        OperatorObject::empty_array(),
        vec![],
        untyped,
        ObjectPosition::user(tokens.call_position(name, inner)?),
    );
    let root = graph::append_constant_call(
        program,
        OperatorObject::Builtin {
            registry: crate::frel::CALCITE.into(),
            registry_version: "1".into(),
            key: "SqlStdOperatorTable.CAST".into(),
        },
        vec![input],
        ty,
        ObjectPosition::user(tokens.call_position(cast_name, outer)?),
    );
    let show = |quoted| format!("CAST(ARRAY() AS {} ARRAY)", spelling.spelling(quoted));
    let mut display = SqlDisplay::atom(show(true));
    display.diagnostic = show(false);
    Ok(Some(ConstantOperand {
        root,
        ty,
        display,
        folded: false,
        reduction_changed: false,
    }))
}
