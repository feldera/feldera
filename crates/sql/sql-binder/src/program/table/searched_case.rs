//! Bind searched CASE predicates and result arms in the input row's scope.
mod coercion;
mod simplify;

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

fn condition(
    program: &mut Program,
    expr: &Expr,
    references: ColumnReferences,
    tokens: &DeclarationTokens,
    position: &Coordinates,
) -> Result<ProjectionExpression, Failure> {
    let (inner, enclosing) = without_parentheses(expr);
    let mut bound = if let Some(comparison) = filter::comparison::Comparison::parse(inner) {
        let arithmetic = super::arithmetic::Arithmetic {
            tokens,
            reduce_constants: program.context.options.language.optimization_level >= 2,
        };
        let types = &mut program.table.type_table;
        let predicate = comparison.bind(
            types,
            &|expr| references.bind(expr),
            &arithmetic,
            enclosing,
            references.spelling(),
            filter::comparison::Context::Match,
        )?;
        ProjectionExpression::new(predicate.into_scalar(types))
    } else {
        bind_operand(program, expr, references, tokens)?
    };
    let types = &mut program.table.type_table;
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
    let mut bound = Vec::with_capacity(branches.len());
    for branch in branches {
        let condition = condition(program, &branch.condition, references, tokens, &position)?;
        let arm = bind_operand(program, &branch.result, references, tokens)?;
        bound.push(Branch { condition, arm });
    }
    let types = &mut program.table.type_table;
    let mut default = match otherwise {
        Some(expr) => bind_operand(program, expr, references, tokens)?,
        None => ProjectionExpression::new((
            ProjectValue::Null(graph::insert_type(
                types,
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
            coercion::text(types, &mut b.arm, tokens, &syntax.result, optimize)?;
        }
        if let Some(expr) = otherwise {
            coercion::text(types, &mut default, tokens, expr, optimize)?;
        }
    }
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
    let reduced = fields().any(|f| f.reduced);
    let evaluation_failed = fields().any(|f| f.evaluation_failed);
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
    let original = fields()
        .any(|f| f.before_evaluation.is_some())
        .then(|| build(true))
        .transpose()?;
    Ok(ProjectionExpression {
        expression: (value, pretty, diagnostic),
        before_evaluation: original,
        reduced,
        evaluation_failed,
    })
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
