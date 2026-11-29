//! Bind searched CASE predicates and result arms in the input row's scope.
mod coercion;
mod constant;
mod simplify;

pub(in crate::program) use constant::bind as constant;

use super::{
    ColumnReferences, DeclarationTokens, ProjectValue, ProjectionExpression, bind_operand, filter,
};
use crate::{
    Expr, Failure,
    frel::CALCITE,
    program::{graph, without_parentheses},
    unsupported,
};
use feldera_sql_rel_model::{
    TypeId, TypeTable,
    expression_objects::ObjectPosition,
    program::Program,
    relation_metadata::Coordinates,
    types::{SqlType, TypeKind},
};
use sqlparser_064::ast::CaseWhen;
use std::fmt::Write;

struct Branch<T> {
    condition: T,
    arm: T,
}

fn call(
    key: &'static str,
    args: impl IntoIterator<Item = ProjectValue>,
    ty: TypeId,
    position: &ObjectPosition,
) -> ProjectValue {
    ProjectValue::Call {
        registry: CALCITE,
        key,
        arguments: args.into_iter().map(Into::into).collect(),
        ty,
        position: position.clone(),
    }
}

fn require_boolean(
    types: &mut TypeTable,
    mut bound: ProjectionExpression,
    tokens: &DeclarationTokens,
    position: &Coordinates,
) -> Result<ProjectionExpression, Failure> {
    match types.types[bound.expression.0.ty().0 as usize].kind {
        TypeKind::Boolean {} => (),
        TypeKind::Null {} => {
            bound.expression.0 =
                ProjectValue::Null(graph::insert_type(types, filter::boolean(true)))
        }
        _ => {
            return Err(
                tokens.compilation_error(position.clone(), "Expected a boolean type".into())
            );
        }
    }
    Ok(bound)
}

pub(super) fn bind(
    program: &mut Program,
    references: ColumnReferences,
    tokens: &DeclarationTokens,
    branches: &[CaseWhen],
    otherwise: Option<&Expr>,
    position: Coordinates,
) -> Result<ProjectionExpression, Failure> {
    let fold = program.context.options.language.optimization_level >= 2;
    bind_with(
        program,
        tokens,
        branches,
        otherwise,
        position,
        fold,
        |program, expr, context| {
            let (inner, enclosing) = without_parentheses(expr);
            if let Some(comparison) = filter::comparison::Comparison::parse(inner) {
                let arithmetic = super::arithmetic::Arithmetic {
                    tokens,
                    reduce_constants: fold,
                };
                let types = &mut program.table.type_table;
                let predicate = comparison.bind(
                    types,
                    &|expr| references.bind(expr),
                    &arithmetic,
                    enclosing,
                    references.spelling(),
                    context,
                )?;
                let mut field = ProjectionExpression::new(predicate.into_scalar(types));
                field.reduced = fold
                    && super::closed::is_closed(inner)
                    && matches!(field.expression.0, ProjectValue::Literal { .. });
                Ok(field)
            } else {
                bind_operand(program, expr, references, tokens)
            }
        },
    )
}

fn bind_with(
    program: &mut Program,
    tokens: &DeclarationTokens,
    branches: &[CaseWhen],
    otherwise: Option<&Expr>,
    position: Coordinates,
    fold: bool,
    operand: impl Fn(
        &mut Program,
        &Expr,
        filter::comparison::Context,
    ) -> Result<ProjectionExpression, Failure>,
) -> Result<ProjectionExpression, Failure> {
    use filter::comparison::Context::{Match, Scalar};
    let mut bound = Vec::with_capacity(branches.len());
    for branch in branches {
        let condition = operand(program, &branch.condition, Match)?;
        let condition =
            require_boolean(&mut program.table.type_table, condition, tokens, &position)?;
        let arm = operand(program, &branch.result, Scalar)?;
        bound.push(Branch { condition, arm });
    }
    let mut default = match otherwise {
        Some(expr) => operand(program, expr, Scalar)?,
        None => ProjectionExpression::new((
            ProjectValue::Null(graph::insert_type(
                &mut program.table.type_table,
                SqlType {
                    kind: TypeKind::Null {},
                    nullable: true,
                    origin: feldera_sql_rel_model::source::Origin::Absent {},
                },
            )),
            "NULL".into(),
            "NULL".into(),
        )),
    };
    let types = &mut program.table.type_table;
    let optimize = program.context.options.language.optimization_level >= 2;
    let has_text = bound.iter().map(|b| &b.arm).chain([&default]).any(|field| {
        matches!(
            types.types[field.expression.0.ty().0 as usize].kind,
            TypeKind::Character { .. }
        )
    });
    if has_text {
        for (b, syntax) in bound.iter_mut().zip(branches) {
            coercion::text(types, &mut b.arm, tokens, &syntax.result, fold)?;
        }
        if let Some(expr) = otherwise {
            coercion::text(types, &mut default, tokens, expr, fold)?;
        }
    }
    let closed = otherwise.is_none_or(super::closed::is_closed)
        && branches.iter().all(|branch| {
            super::closed::is_closed(&branch.condition) && super::closed::is_closed(&branch.result)
        });
    let otherwise = default;
    let mut pretty = String::from("CASE");
    let mut diagnostic = String::from("(CASE");
    for Branch { condition, arm } in &bound {
        write!(
            pretty,
            " WHEN {} THEN {}",
            condition.expression.1, arm.expression.1
        )
        .expect("writing to String");
        write!(
            diagnostic,
            " WHEN {} THEN {}",
            condition.expression.2, arm.expression.2
        )
        .expect("writing to String");
    }
    write!(pretty, " ELSE {} END", otherwise.expression.1).expect("writing to String");
    write!(diagnostic, " ELSE {} END)", otherwise.expression.2).expect("writing to String");
    let fields = || {
        bound
            .iter()
            .flat_map(|b| [&b.condition, &b.arm])
            .chain([&otherwise])
    };
    // For a row-dependent CASE the executor first tries the constant subexpressions
    // as a batch, before normalization drops any unreachable arms.
    let mut reduced =
        fields().any(|f| f.reduced) && (closed || !fields().any(|f| f.evaluation_failed));
    let mut arms = bound
        .iter()
        .map(|b| b.arm.expression.0.ty())
        .chain([otherwise.expression.0.ty()]);
    let first = arms.next().expect("CASE has a default arm");
    let result = arms.try_fold(first, |left, right| {
        coercion::common_result(types, left, right, tokens, &position)
    })?;
    let position = ObjectPosition::user(position);
    let mut build = |original| {
        let value = |field: &ProjectionExpression| {
            if original && let Some(v) = &field.before_evaluation {
                v.clone()
            } else {
                field.expression.0.clone()
            }
        };
        let mut branches = Vec::with_capacity(bound.len());
        for b in &bound {
            branches.push(Branch {
                condition: value(&b.condition),
                arm: coercion::arm(types, value(&b.arm), result, &position, optimize)?,
            });
        }
        let default = coercion::arm(types, value(&otherwise), result, &position, optimize)?;
        let expr = if optimize {
            simplify::case(types, branches, default, result, &position)?
        } else {
            case_call(branches, default, result, &position)
        };
        Ok::<_, Failure>(
            if matches!(
                types.types[result.0 as usize].kind,
                TypeKind::Decimal { .. }
            ) && matches!(
                expr,
                ProjectValue::Call {
                    key: "SqlStdOperatorTable.CASE",
                    ..
                }
            ) {
                expr.annotate_decimal(position.clone())
            } else {
                expr
            },
        )
    };
    let value = build(false)?;
    if fold
        && !matches!(
            &value,
            ProjectValue::Call {
                key: "SqlStdOperatorTable.CASE",
                ..
            }
        )
        && closed
    {
        reduced = true;
    }
    let original = fields()
        .any(|f| f.before_evaluation.is_some())
        .then(|| build(true))
        .transpose()?;
    Ok(ProjectionExpression {
        expression: (value, pretty, diagnostic),
        before_evaluation: original,
        reduced,
        evaluation_failed: evaluation_failed(&bound, &otherwise),
    })
}

/// Validation binds every arm. The executor can fail only in conditions and
/// results that a row could reach.
fn evaluation_failed(
    branches: &[Branch<ProjectionExpression>],
    otherwise: &ProjectionExpression,
) -> bool {
    use feldera_sql_rel_model::literals::LiteralValue;
    for Branch { condition, arm } in branches {
        if condition.evaluation_failed {
            return true;
        }
        match &condition.expression.0 {
            ProjectValue::Null(_)
            | ProjectValue::Literal {
                value: LiteralValue::Boolean { value: false },
                ..
            } => continue,
            ProjectValue::Literal {
                value: LiteralValue::Boolean { value: true },
                ..
            } => return arm.evaluation_failed,
            _ if arm.evaluation_failed => return true,
            _ => (),
        }
    }
    otherwise.evaluation_failed
}

fn case_call(
    branches: Vec<Branch<ProjectValue>>,
    otherwise: ProjectValue,
    ty: TypeId,
    position: &ObjectPosition,
) -> ProjectValue {
    call(
        "SqlStdOperatorTable.CASE",
        branches
            .into_iter()
            .flat_map(|b| [b.condition, b.arm])
            .chain([otherwise]),
        ty,
        position,
    )
}
