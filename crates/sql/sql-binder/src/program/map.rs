//! Type MAP keys and values independently, then fold constant constructors.

use super::{
    ConstantFolding, ConstantOperand, ConstantScope, array, constant_operand, graph,
    literal_type::widen, source::SqlDisplay,
};
use crate::{Failure, unsupported};
use feldera_sql_rel_model::{
    ValidationLimits,
    constant_collection::ConstantValue,
    expression_objects::{ObjectKind, ObjectPosition},
    expressions::ExprId,
    operators::{ARRAY_CONSTRUCTOR_KEY, MAP_CONSTRUCTOR_KEY},
    program::Program,
    relation_metadata::Coordinates,
    source::Origin,
    types::{SqlType, TypeKind},
};
use sqlparser_064::ast::Map;
use std::collections::{HashMap, hash_map::Entry};

pub(super) fn bind(
    program: &mut Program,
    scope: &ConstantScope,
    map: &Map,
    position: Coordinates,
    batch: ConstantFolding,
) -> Result<ConstantOperand, Failure> {
    if map.trailing_key.is_some() {
        return Err(scope
            .tokens
            .compilation_error(position, "Map requires an even number of arguments".into()));
    }
    if map.entries.is_empty() {
        return Err(scope
            .tokens
            .compilation_error(position, "Map requires at least 2 arguments".into()));
    }
    let checkpoint = graph::ExpressionCheckpoint::new(program);
    let child_scope = ConstantScope {
        array_context: scope.array_context.nested(),
        ..*scope
    };
    let mut pairs = Vec::with_capacity(map.entries.len());
    let null = SqlType {
        kind: TypeKind::Null {},
        nullable: false,
        origin: Origin::Absent {},
    };
    let mut common = [null.clone(), null];
    for entry in &map.entries {
        let key = constant_operand(program, &child_scope, &entry.key, batch)?;
        let value = constant_operand(program, &child_scope, &entry.value, batch)?;
        for (arg, target) in [&key, &value].into_iter().zip(&mut common) {
            let ty = &program.table.type_table.types[arg.ty.0 as usize];
            widen(&mut target.kind, &ty.kind)?;
            target.nullable |= ty.nullable;
        }
        pairs.push([key, value]);
    }
    if let Some(name) = match common[0].kind {
        TypeKind::Null {} => Some("NULL"),
        TypeKind::Map { .. } => Some("MAP"),
        _ => None,
    } {
        // TypeCompiler rejects the key while converting the inferred row type.
        let absent = Coordinates {
            line: 0,
            column: 0,
            end_line: 0,
            end_column: 0,
            quoted: false,
        };
        return Err(scope
            .tokens
            .compilation_error(absent, format!("MAP key type cannot be {name}")));
    }
    let reduce = matches!(batch, ConstantFolding::Enabled(_))
        && common.iter().all(|t| array::can_fold_elements(&t.kind))
        && pairs
            .iter()
            .flatten()
            .all(|arg| array::is_constant_collection(program, arg.root));
    let mut changed = pairs.iter().flatten().any(|arg| arg.reduction_changed);
    let mut roots = Vec::with_capacity(pairs.len() * 2);
    let mut pretty = Vec::with_capacity(roots.capacity());
    let mut diagnostic = Vec::with_capacity(roots.capacity());
    for pair in pairs {
        for (mut arg, target) in pair.into_iter().zip(&common) {
            changed |= coerce(program, &mut arg, target, scope.array_context, reduce)?;
            pretty.push(arg.display.pretty);
            diagnostic.push(arg.display.diagnostic);
            roots.push(arg.root);
        }
    }
    if reduce && roots.len() > 2 {
        changed |= fold_duplicates(program, checkpoint, &mut roots)?;
    }
    let [key, value] = common.map(|ty| graph::insert_type(&mut program.table.type_table, ty));
    let ty = graph::insert_type(
        &mut program.table.type_table,
        SqlType {
            nullable: false,
            kind: TypeKind::Map { key, value },
            origin: Origin::Absent {},
        },
    );
    let position = if reduce && changed {
        ObjectPosition::Absent {}
    } else {
        ObjectPosition::user(position)
    };
    let root = graph::append_calcite_call(program, MAP_CONSTRUCTOR_KEY, roots, ty, position);
    let mut display = SqlDisplay::atom(format!("MAP[{}]", pretty.join(", ")));
    display.diagnostic = format!("(MAP[{}])", diagnostic.join(", "));
    Ok(ConstantOperand {
        root,
        ty,
        display,
        folded: false,
        reduction_changed: changed,
    })
}

/// UNNEST keeps bare NULL operands untyped until the executor reduces the call.
fn coerce(
    program: &mut Program,
    arg: &mut ConstantOperand,
    target: &SqlType,
    context: array::Context,
    reduce: bool,
) -> Result<bool, Failure> {
    let source = &program.table.type_table.types[arg.ty.0 as usize];
    if source.kind == target.kind && source.nullable == target.nullable {
        return Ok(false);
    }
    arg.display.pretty = format!(
        "CAST({} AS {})",
        arg.display.pretty,
        array::cast_type(&target.kind, true)?
    );
    arg.display.diagnostic = format!(
        "CAST({} AS {})",
        arg.display.diagnostic,
        array::cast_type(&target.kind, false)?
    );
    let untyped = matches!(source.kind, TypeKind::Null {}) && context == array::Context::Unnest;
    if source.kind == target.kind || (untyped && !reduce) {
        return Ok(false);
    }
    let ty = SqlType {
        nullable: source.nullable,
        ..target.clone()
    };
    let expr = &mut program.expressions.expressions[arg.root.0 as usize];
    let ObjectKind::Literal { literal } = &mut expr.kind else {
        return Err(unsupported(
            "computed MAP component requires a widening cast",
        ));
    };
    literal.value = array::element_value(&target.kind, &literal.value)?;
    arg.ty = graph::insert_type(&mut program.table.type_table, ty);
    literal.ty = arg.ty;
    expr.ty = arg.ty;
    Ok(untyped)
}

/// Calcite's map executor retains the first key position and the last value.
fn fold_duplicates(
    program: &mut Program,
    checkpoint: graph::ExpressionCheckpoint,
    roots: &mut Vec<ExprId>,
) -> Result<bool, Failure> {
    let mut limits = ValidationLimits::default();
    let mut read = |root| {
        ConstantValue::read(
            &program.expressions,
            root,
            &mut limits.references,
            limits.depth,
        )
        .ok_or_else(|| unsupported("constant MAP exceeds the expression limits"))
    };
    let mut indices = HashMap::new();
    let mut kept = Vec::new();
    let (pairs, remainder) = roots.as_chunks::<2>();
    debug_assert!(remainder.is_empty());
    for &[key, value] in pairs {
        match indices.entry(read(key)?) {
            Entry::Occupied(entry) => kept[*entry.get() + 1] = value,
            Entry::Vacant(entry) => {
                entry.insert(kept.len());
                kept.extend([key, value]);
            }
        }
    }
    if kept.len() == roots.len() {
        return Ok(false);
    }
    let values = kept.into_iter().map(read).collect::<Result<Vec<_>, _>>()?;
    checkpoint.restore(program);
    *roots = values
        .into_iter()
        .map(|value| emit_reduced(program, value))
        .collect();
    Ok(true)
}

fn emit_reduced(program: &mut Program, value: ConstantValue) -> ExprId {
    let (ty, constructor, args) = match value {
        ConstantValue::Scalar(ty, value) => return graph::append_literal(program, ty, value),
        ConstantValue::Array(ty, args) => (ty, ARRAY_CONSTRUCTOR_KEY, args),
        ConstantValue::Map(ty, args) => (ty, MAP_CONSTRUCTOR_KEY, args),
    };
    let roots = args
        .into_iter()
        .map(|arg| emit_reduced(program, arg))
        .collect();
    graph::append_calcite_call(program, constructor, roots, ty, ObjectPosition::Absent {})
}
