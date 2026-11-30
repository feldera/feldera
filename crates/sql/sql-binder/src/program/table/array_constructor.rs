//! ARRAY expressions over input rows use the same element coercions as
//! literal constructors. Keep the unreduced expression for batch folding.
use super::{ColumnReferences, ProjectionExpression, bind_operand};
use crate::{
    Expr, Failure,
    frel::CALCITE,
    program::{
        array,
        graph::{self, ProjectValue},
        literal_type::widen,
        source::DeclarationTokens,
    },
};
use feldera_sql_rel_model::{
    expression_objects::ObjectPosition,
    operators::ARRAY_CONSTRUCTOR_KEY,
    program::Program,
    relation_metadata::Coordinates,
    source::Origin,
    types::{Cardinality, SqlType, TypeKind},
};
use sqlparser_064::ast::Array;

pub(super) fn bind(
    program: &mut Program,
    position: Coordinates,
    array: &Array,
    references: ColumnReferences,
    tokens: &DeclarationTokens<'_>,
) -> Result<ProjectionExpression, Failure> {
    let fields = array
        .elem
        .iter()
        .map(|arg| bind_operand(program, arg, references, tokens))
        .collect::<Result<Vec<_>, _>>()?;
    let types = &mut program.table.type_table;
    let mut element = SqlType {
        kind: TypeKind::Null {},
        nullable: false,
        origin: Origin::Absent {},
    };
    for field in &fields {
        let input = &types.types[field.expression.0.ty().0 as usize];
        widen(&mut element.kind, &input.kind)?;
        element.nullable |= input.nullable;
    }
    let element_id = graph::insert_type(types, element.clone());
    let ty = graph::insert_type(
        types,
        SqlType {
            kind: TypeKind::Array {
                element: element_id,
                cardinality: Cardinality::Unbounded,
            },
            nullable: false,
            origin: Origin::Absent {},
        },
    );
    let first_kind = fields
        .first()
        .map(|f| types.types[f.expression.0.ty().0 as usize].kind.clone());
    let constructor = |arguments| ProjectValue::Call {
        registry: CALCITE,
        key: ARRAY_CONSTRUCTOR_KEY,
        arguments,
        ty,
        position: ObjectPosition::user(position.clone()),
    };
    let mut pretty = Vec::new();
    let mut diagnostic = Vec::new();
    let mut current = Vec::new();
    let mut original = Vec::new();
    let mut failed = false;
    let mut reduced = false;
    let optimize = program.context.options.language.optimization_level >= 2;
    for (arg, field) in array.elem.iter().zip(fields) {
        let (mut value, mut sql, mut diag) = field.expression;
        let input = &types.types[value.ty().0 as usize];
        failed |= field.evaluation_failed;
        reduced |= field.reduced;
        let before = field.before_evaluation.unwrap_or_else(|| value.clone());
        let bare_null = matches!(input.kind, TypeKind::Null {});
        let display_cast = if bare_null {
            first_kind.as_ref() != Some(&element.kind)
        } else {
            input != &element
        };
        if display_cast {
            sql = format!(
                "CAST({sql} AS {})",
                array::type_sql(types, element_id, true)?
            );
            diag = format!(
                "CAST({diag} AS {})",
                array::type_sql(types, element_id, false)?
            );
        }
        if bare_null {
            value = ProjectValue::Null(element_id);
            original.push(value.clone().into());
        } else if input != &element {
            let target = graph::insert_type(
                types,
                SqlType {
                    nullable: input.nullable,
                    ..element.clone()
                },
            );
            let mut position = tokens.implicit_cast_position(arg)?;
            if matches!(arg, Expr::Identifier(_))
                && let ObjectPosition::Present { position, .. } = &mut position
            {
                // Qualification introduces a generated table identifier in Calcite.
                position.line = 0;
                position.column = 0;
            }
            let cast = |value: ProjectValue| ProjectValue::Call {
                registry: CALCITE,
                key: "SqlStdOperatorTable.CAST",
                arguments: vec![value.into()],
                ty: target,
                position: position.clone(),
            };
            // RexBuilder directly types a literal when the conversion leaves
            // its value unchanged. A column retains its cast until reduction.
            if target == value.ty() && matches!(arg, Expr::Value(_)) {
                original.push(before.into());
            } else {
                original.push(cast(before).into());
                if optimize && target == value.ty() {
                    reduced = true;
                } else {
                    value = cast(value);
                }
            }
        } else {
            original.push(before.into());
        }
        current.push(value.into());
        pretty.push(sql);
        diagnostic.push(diag);
    }
    Ok(ProjectionExpression {
        expression: (
            constructor(current),
            format!("ARRAY[{}]", pretty.join(", ")),
            format!("(ARRAY[{}])", diagnostic.join(", ")),
        ),
        reduced,
        before_evaluation: reduced.then(|| constructor(original)),
        evaluation_failed: failed,
    })
}

/// ARRAY casts preserve the source array and element nullability.
pub(super) fn cast(
    program: &mut Program,
    array: &Expr,
    target: &crate::DataType,
    scope: ColumnReferences,
    tokens: &DeclarationTokens<'_>,
    enclosing: usize,
) -> Result<(graph::ProjectValue, String, String), Failure> {
    let (source, sql, diagnostic) = bind_operand(program, array, scope, tokens)?.expression;
    let types = &mut program.table.type_table;
    let (target, spelling) = super::declare_type(
        types,
        &Default::default(),
        target,
        false,
        feldera_sql_rel_model::ValidationLimits::default().depth,
    )?;
    let ty = array_cast_type(types, source.ty(), target)?;
    let constructor = matches!(crate::program::without_parentheses(array).0, Expr::Array(_));
    let value = if source.ty() == ty
        && (constructor || program.context.options.language.optimization_level >= 2)
    {
        source
    } else {
        graph::ProjectValue::Call {
            registry: CALCITE,
            key: "SqlStdOperatorTable.CAST",
            arguments: vec![source.into()],
            ty,
            position: ObjectPosition::user(
                tokens.cast_position(tokens.literal_span(array)?, enclosing)?,
            ),
        }
    };
    Ok((
        value,
        spelling.cast(&sql, true, false),
        spelling.cast(&diagnostic, false, false),
    ))
}

/// Replace each element kind while preserving nullability at every array level.
fn array_cast_type(
    types: &mut feldera_sql_rel_model::TypeTable,
    source: feldera_sql_rel_model::TypeId,
    target: feldera_sql_rel_model::TypeId,
) -> Result<feldera_sql_rel_model::TypeId, Failure> {
    let from = &types.types[source.0 as usize];
    let to = &types.types[target.0 as usize];
    let nullable = from.nullable;
    let kind = match (&from.kind, &to.kind) {
        (
            TypeKind::Array { element: a, .. },
            TypeKind::Array {
                element: b,
                cardinality,
            },
        ) => {
            let (a, b, cardinality) = (*a, *b, *cardinality);
            TypeKind::Array {
                element: array_cast_type(types, a, b)?,
                cardinality,
            }
        }
        (a, b) if a == b || a.supports_column_cast_to(b) || matches!(a, TypeKind::Null {}) => {
            b.clone()
        }
        _ => return Err(crate::unsupported("unsupported ARRAY element cast")),
    };
    Ok(graph::insert_type(
        types,
        SqlType {
            kind,
            nullable,
            origin: Origin::Absent {},
        },
    ))
}

/// Fold integer ARRAY casts after CASE selects a constant arm. Each intervening
/// element cast must succeed before it can be removed.
pub(super) fn fold_integer_cast(
    types: &mut feldera_sql_rel_model::TypeTable,
    value: &ProjectValue,
    target: feldera_sql_rel_model::TypeId,
) -> Option<ProjectValue> {
    use graph::TableOperand;
    let mut casts = vec![target];
    let mut source = value;
    let values = loop {
        match source {
            ProjectValue::Call {
                key: "SqlStdOperatorTable.CAST",
                arguments,
                ty,
                ..
            } => {
                let [TableOperand::Computed(inner)] = arguments.as_slice() else {
                    return None;
                };
                casts.push(*ty);
                source = inner;
            }
            ProjectValue::Constant(scalar) => break scalar.integer_array()?,
            _ => return None,
        }
    };
    for ty in casts {
        let TypeKind::Array { element, .. } = types.types[ty.0 as usize].kind else {
            return None;
        };
        let element = &types.types[element.0 as usize];
        let TypeKind::Integer {
            signed: true,
            width,
        } = element.kind
        else {
            return None;
        };
        if values.iter().any(|n| match n {
            Some(n) => !width.contains_signed(*n),
            None => !element.nullable,
        }) {
            return None;
        }
    }
    let output = types.types[target.0 as usize].clone();
    let TypeKind::Array { element, .. } = output.kind else {
        return None;
    };
    let literal_type = graph::insert_type(
        types,
        SqlType {
            nullable: false,
            ..types.types[element.0 as usize].clone()
        },
    );
    let ty = graph::insert_type(
        types,
        SqlType {
            nullable: false,
            ..output
        },
    );
    let arguments = values
        .into_iter()
        .map(|n| match n {
            Some(value) => TableOperand::Integer {
                value,
                ty: literal_type,
            },
            None => TableOperand::Null(element),
        })
        .collect();
    let array = ProjectValue::Call {
        registry: CALCITE,
        key: ARRAY_CONSTRUCTOR_KEY,
        arguments,
        ty,
        position: ObjectPosition::Absent {},
    };
    Some(super::constants::as_output(&array.into(), target))
}
