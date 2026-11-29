//! Bind MAP_CONTAINS_KEY and reduce lookups with constant, comparable keys.

use super::{
    ConstantFolding, ConstantOperand, ConstantScope, array, constant_operand, graph,
    source::{DeclarationTokens, SqlDisplay},
};
use crate::{Expr, Failure, unsupported};
use feldera_sql_rel_model::{
    TypeId, TypeTable, ValidationLimits,
    constant_collection::ConstantValue,
    expression_objects::ObjectPosition,
    literals::LiteralValue,
    operators::MapLookup,
    program::Program,
    relation_metadata::Coordinates,
    source::Origin,
    type_name::{Spelling, format_type},
    types::{IntegerWidth, SqlType, TypeKind},
};

pub(super) fn arguments<'a>(
    args: &[&'a Expr],
    tokens: &DeclarationTokens,
    position: &Coordinates,
) -> Result<[&'a Expr; 2], Failure> {
    args.try_into().map_err(|_| {
        tokens.compilation_error(
            position.clone(),
            "Invalid number of arguments to function 'MAP_CONTAINS_KEY'. Was expecting 2 arguments"
                .into(),
        )
    })
}

pub(super) fn display(map: (&str, &str), key: (&str, &str), wrapped: bool) -> SqlDisplay {
    let name = super::text_function::display_name("MAP_CONTAINS_KEY", wrapped, true);
    let mut sql = SqlDisplay::atom(format!("{name}({}, {})", map.0, key.0));
    sql.diagnostic = if wrapped {
        format!("map_contains_key({}, {})", map.1, key.1)
    } else {
        format!("(MAP_CONTAINS_KEY({}, {}))", map.1, key.1)
    };
    sql
}

/// A bare NULL map takes its key type from the search operand. Its value is unobservable.
pub(super) fn inferred_null_map(types: &mut TypeTable, search: TypeId) -> TypeId {
    let search = &types.types[search.0 as usize];
    let key = if matches!(search.kind, TypeKind::Null {}) {
        SqlType::signed_integer(IntegerWidth::I32, false)
    } else {
        SqlType {
            nullable: false,
            ..search.clone()
        }
    };
    let key = graph::insert_type(types, key);
    let value = graph::insert_type(
        types,
        SqlType {
            kind: TypeKind::Null {},
            nullable: true,
            origin: Origin::Absent {},
        },
    );
    graph::insert_type(
        types,
        SqlType {
            kind: TypeKind::Map { key, value },
            nullable: true,
            origin: Origin::Absent {},
        },
    )
}

pub(super) fn signature(
    types: &TypeTable,
    map: TypeId,
    search: TypeId,
    tokens: &DeclarationTokens,
    position: &Coordinates,
) -> Result<MapLookup, Failure> {
    if let Some(lookup) = MapLookup::resolve(types, map, search) {
        return Ok(lookup);
    }
    let name = |ty| format_type(types, ty, Spelling::Signature).map_err(unsupported);
    let diagnostic = if let TypeKind::Map { key, .. } = types.types[map.0 as usize].kind {
        let stored = &types.types[key.0 as usize].kind;
        let sought = &types.types[search.0 as usize].kind;
        let numeric = |ty: &TypeKind| {
            matches!(
                ty,
                TypeKind::Integer { .. } | TypeKind::Decimal { .. } | TypeKind::Float { .. }
            )
        };
        let other = |ty: &TypeKind| {
            matches!(
                ty,
                TypeKind::Character { .. } | TypeKind::Boolean {} | TypeKind::Array { .. }
            )
        };
        if !(numeric(stored) && other(sought) || other(stored) && numeric(sought)) {
            return Err(unsupported("unsupported MAP_CONTAINS_KEY coercion"));
        }
        format!("{} is not comparable to {}", name(key)?, name(search)?)
    } else {
        format!(
            "Cannot apply 'MAP_CONTAINS_KEY' to arguments of type 'MAP_CONTAINS_KEY(<{}>, <{}>)'. Supported form(s): 'MAP_CONTAINS_KEY(<EQUIVALENT_TYPE>, <EQUIVALENT_TYPE>)'",
            name(map)?,
            name(search)?
        )
    };
    Err(tokens.compilation_error(position.clone(), diagnostic))
}

fn fold_lookup(
    program: &Program,
    map: &ConstantOperand,
    key: &ConstantOperand,
    lookup: &MapLookup,
) -> Result<Option<LiteralValue>, Failure> {
    let types = &program.table.type_table;
    let search = &types.types[key.ty.0 as usize].kind;
    let stored = &types.types[lookup.key.0 as usize].kind;
    if matches!(search, TypeKind::Float { .. })
        || !(search == stored || matches!(search, TypeKind::Null {}))
        || !array::is_constant_collection(program, map.root)
        || !array::is_constant_collection(program, key.root)
    {
        return Ok(None);
    }
    let graph = &program.expressions;
    if [map.root, key.root].iter().any(|&id| {
        graph
            .literal(id)
            .is_some_and(|lit| matches!(lit.value, LiteralValue::Null {}))
    }) {
        return Ok(Some(LiteralValue::Null {}));
    }
    let Some((_, pairs)) = graph.scalar_call(map.root) else {
        return Ok(None);
    };
    let limits = ValidationLimits::default();
    let mut budget = limits.references;
    let mut read = |id| {
        ConstantValue::read(graph, id, &mut budget, limits.depth)
            .ok_or_else(|| unsupported("MAP lookup exceeds the expression limits"))
    };
    let sought = read(key.root)?;
    let (entries, remainder) = pairs.as_chunks::<2>();
    debug_assert!(remainder.is_empty());
    for &[stored_key, _] in entries {
        let stored = read(stored_key)?;
        // Lookup types already agree on the value representation. Top-level
        // nullability does not affect equality of two present keys.
        let equal = match (&stored, &sought) {
            (ConstantValue::Scalar(_, a), ConstantValue::Scalar(_, b)) => a == b,
            (ConstantValue::Array(_, a), ConstantValue::Array(_, b)) => a == b,
            _ => false,
        };
        if equal {
            return Ok(Some(LiteralValue::Boolean { value: true }));
        }
    }
    Ok(Some(LiteralValue::Boolean { value: false }))
}

pub(super) fn bind(
    program: &mut Program,
    scope: &ConstantScope,
    args: &[&Expr],
    position: Coordinates,
    batch: ConstantFolding,
) -> Result<ConstantOperand, Failure> {
    let [map_expr, key_expr] = arguments(args, scope.tokens, &position)?;
    let checkpoint = graph::ExpressionCheckpoint::new(program);
    let wrapped = args
        .iter()
        .copied()
        .any(super::literal::has_supplementary_string);
    let child_scope = ConstantScope {
        array_context: array::Context::MapLookup,
        ..*scope
    };
    let (map, key) = if super::literal::is_null_literal(map_expr) {
        let key = constant_operand(program, &child_scope, key_expr, batch)?;
        let ty = inferred_null_map(&mut program.table.type_table, key.ty);
        let map = ConstantOperand {
            root: graph::append_literal(program, ty, LiteralValue::Null {}),
            ty,
            display: SqlDisplay::atom("NULL".into()),
            folded: true,
            reduction_changed: false,
        };
        (map, key)
    } else {
        (
            constant_operand(program, &child_scope, map_expr, batch)?,
            constant_operand(program, &child_scope, key_expr, batch)?,
        )
    };
    let lookup = signature(
        &program.table.type_table,
        map.ty,
        key.ty,
        scope.tokens,
        &position,
    )?;
    let value = if matches!(batch, ConstantFolding::Enabled(_)) {
        fold_lookup(program, &map, &key, &lookup)?
    } else {
        None
    };
    let ty = graph::insert_type(&mut program.table.type_table, lookup.result);
    let folded = value.is_some();
    let root = match value {
        Some(value) => {
            checkpoint.restore(program);
            graph::append_literal(program, ty, value)
        }
        None => graph::append_calcite_call(
            program,
            MapLookup::KEY,
            vec![map.root, key.root],
            ty,
            ObjectPosition::user(position),
        ),
    };
    Ok(ConstantOperand {
        root,
        ty,
        display: display(
            (&map.display.pretty, &map.display.diagnostic),
            (&key.display.pretty, &key.display.diagnostic),
            wrapped,
        ),
        folded,
        reduction_changed: folded || map.reduction_changed || key.reduction_changed,
    })
}
