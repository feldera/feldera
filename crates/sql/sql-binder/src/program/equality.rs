//! Structured warnings for constructs that compare floating-point keys.

use super::{source::DeclarationTokens, source_origin};
use crate::{Failure, Select};
use feldera_sql_rel_model::{
    TypeId, TypeTable,
    catalog::Name,
    diagnostics::{FrontendWarning, floating_subject, floating_type},
    relation_metadata::Coordinates,
};
use sqlparser_064::ast::Distinct;

fn warning(
    tokens: &DeclarationTokens<'_>,
    position: Coordinates,
    construct: &str,
    subject: &str,
) -> Result<FrontendWarning, Failure> {
    Ok(FrontendWarning {
        context: source_origin(&tokens.range()?),
        range: source_origin(&position),
        category: "Floating point equality".into(),
        continuation: false,
        message: feldera_sql_rel_model::diagnostics::floating_equality_message(construct, subject),
    })
}

pub(super) fn key(
    types: &TypeTable,
    ty: TypeId,
    construct: &str,
    tokens: &DeclarationTokens<'_>,
    position: impl FnOnce() -> Result<Coordinates, Failure>,
) -> Result<Option<FrontendWarning>, Failure> {
    let Some(name) = floating_type(types, ty) else {
        return Ok(None);
    };
    let subject = floating_subject(name);
    warning(tokens, position()?, construct, &subject).map(Some)
}

pub(super) fn distinct(
    types: &TypeTable,
    select: &Select,
    fields: &[(Name, TypeId)],
    tokens: &DeclarationTokens<'_>,
) -> Result<Option<FrontendWarning>, Failure> {
    if !matches!(select.distinct, Some(Distinct::Distinct)) {
        return Ok(None);
    }
    columns(
        types,
        fields.iter().map(|(name, ty)| (name, *ty)),
        "DISTINCT",
        tokens,
        || tokens.distinct_position(select.select_token.0.span),
    )
}

pub(super) fn columns<'a>(
    types: &TypeTable,
    fields: impl Iterator<Item = (&'a Name, TypeId)>,
    construct: &str,
    tokens: &DeclarationTokens<'_>,
    position: impl FnOnce() -> Result<Coordinates, Failure>,
) -> Result<Option<FrontendWarning>, Failure> {
    let names = fields
        .filter(|(_, ty)| floating_type(types, *ty).is_some())
        .map(|(name, _)| format!("'{}'", name.name))
        .collect::<Vec<_>>();
    let subject = match names.as_slice() {
        [] => return Ok(None),
        [one] => format!("the floating point values in column {one}"),
        [first, second] => format!("the floating point values in columns {first} and {second}"),
        [rest @ .., last] => format!(
            "the floating point values in columns {}, and {last}",
            rest.join(", ")
        ),
    };
    warning(tokens, position()?, construct, &subject).map(Some)
}

fn row_comparison_message(op: &str, top_level: bool) -> String {
    let reason = if top_level {
        let alternative = match op {
            "=" => "consider using 'IS NOT DISTINCT FROM' (or its shorthand '<=>') instead",
            "<>" => "consider using 'IS DISTINCT FROM' instead",
            _ => "compare their fields instead",
        };
        format!("ROW values cannot be compared using '{op}'; {alternative}")
    } else {
        format!("ARRAY and MAP values that contain ROW values cannot be compared using '{op}'")
    };
    format!("{reason}.\nSee https://docs.feldera.com/sql/comparisons#comparing-row-values")
}

pub(super) fn row_comparison_error(
    tokens: &DeclarationTokens,
    position: Coordinates,
    op: &str,
    top_level: bool,
) -> Failure {
    let mut diagnostics = super::diagnostics::StatementDiagnostics::new(source_origin(&position));
    diagnostics.push(
        "Unsupported comparison",
        row_comparison_message(op, top_level),
        source_origin(&position),
        false,
    );
    diagnostics.failure(tokens.sql, "Stopping compilation due to errors")
}

/// Visit this SELECT's expressions. Nested queries resolve columns in their own scope.
fn visit_comparisons(
    nodes: &impl sqlparser_064::ast::Visit,
    check: impl FnMut(&crate::Expr, usize) -> Result<(), Failure>,
) -> Result<(), Failure> {
    use sqlparser_064::ast::{Expr, Query, Visitor};
    use std::ops::ControlFlow;
    struct Comparisons<F> {
        check: F,
        nested_queries: usize,
        parentheses: usize,
    }

    impl<F: FnMut(&Expr, usize) -> Result<(), Failure>> Visitor for Comparisons<F> {
        type Break = Failure;

        fn pre_visit_query(&mut self, _: &Query) -> ControlFlow<Failure> {
            self.nested_queries += 1;
            ControlFlow::Continue(())
        }

        fn post_visit_query(&mut self, _: &Query) -> ControlFlow<Failure> {
            self.nested_queries -= 1;
            ControlFlow::Continue(())
        }

        fn pre_visit_expr(&mut self, expr: &Expr) -> ControlFlow<Failure> {
            if matches!(expr, Expr::Nested(_)) {
                self.parentheses += 1;
            } else {
                let enclosing = std::mem::take(&mut self.parentheses);
                if self.nested_queries == 0
                    && let Err(error) = (self.check)(expr, enclosing)
                {
                    return ControlFlow::Break(error);
                }
            }
            ControlFlow::Continue(())
        }
    }

    let mut visitor = Comparisons {
        check,
        nested_queries: 0,
        parentheses: 0,
    };
    match nodes.visit(&mut visitor) {
        ControlFlow::Continue(()) => Ok(()),
        ControlFlow::Break(error) => Err(error),
    }
}

/// Replace a plan error with the full diagnostic batch for its SELECT scope.
/// A different binding error, or an error in a nested scope, keeps its diagnostics.
pub(super) fn validated_error(
    failure: Failure,
    validate: impl FnOnce() -> Result<Vec<FrontendWarning>, Failure>,
) -> Failure {
    if let Some(first) = failure.compiler_diagnostic()
        && first.error_type == "Unsupported comparison"
        && let Err(batch) = validate()
        && batch
            .compiler_diagnostics()
            .any(|diagnostic| diagnostic == first)
    {
        return batch;
    }
    failure
}

/// The validator warns about equality first. The later relational plan check
/// reports every unsupported comparison it finds and adds a terminal error.
pub(super) fn comparisons(
    nodes: &impl sqlparser_064::ast::Visit,
    types: &TypeTable,
    tokens: &DeclarationTokens<'_>,
    column_type: impl Fn(&crate::Expr) -> Option<TypeId>,
) -> Result<Vec<FrontendWarning>, Failure> {
    use feldera_sql_rel_model::types::TypeKind;
    use sqlparser_064::ast::{BinaryOperator, Expr};
    let mut warnings = Vec::new();
    let mut errors = Vec::new();
    visit_comparisons(nodes, |expr, enclosing| {
        let (left, right, op) = match expr {
            Expr::BinaryOp { left, op, right } => (
                left,
                right,
                match op {
                    BinaryOperator::Eq => "=",
                    BinaryOperator::NotEq => "<>",
                    BinaryOperator::Spaceship => "<=>",
                    BinaryOperator::Lt => "<",
                    BinaryOperator::Gt => ">",
                    BinaryOperator::LtEq => "<=",
                    BinaryOperator::GtEq => ">=",
                    _ => return Ok(()),
                },
            ),
            Expr::IsNotDistinctFrom(left, right) => (left, right, "IS NOT DISTINCT FROM"),
            Expr::IsDistinctFrom(left, right) => (left, right, "IS DISTINCT FROM"),
            _ => return Ok(()),
        };
        let operands = [left, right].map(|expr| column_type(super::without_parentheses(expr).0));
        let ordered = matches!(op, "<" | ">" | "<=" | ">=");
        let position = || tokens.arithmetic_position(left, right, enclosing);
        if !ordered {
            for ty in operands.into_iter().flatten() {
                if let Some(warning) = key(types, ty, op, tokens, position)? {
                    warnings.push(warning);
                    break;
                }
            }
        }
        if let [Some(a), Some(b)] = operands
            && types.types[a.0 as usize].kind == types.types[b.0 as usize].kind
            && (ordered || matches!(op, "=" | "<>"))
        {
            let is_row = matches!(types.types[a.0 as usize].kind, TypeKind::Row { .. });
            if is_row || ordered && contains_row(types, a) {
                errors.push((
                    source_origin(&position()?),
                    row_comparison_message(op, is_row),
                ));
            }
        }
        Ok(())
    })?;
    if errors.is_empty() {
        return Ok(warnings);
    }
    let mut diagnostics =
        super::diagnostics::StatementDiagnostics::new(source_origin(&tokens.range()?));
    for warning in warnings {
        diagnostics.warning(warning);
    }
    for (span, message) in errors {
        diagnostics.push("Unsupported comparison", message, span, false);
    }
    Err(diagnostics.failure(tokens.sql, "Stopping compilation due to errors"))
}

fn contains_row(types: &TypeTable, ty: TypeId) -> bool {
    use feldera_sql_rel_model::types::TypeKind;
    let mut pending = vec![ty];
    let mut seen = std::collections::HashSet::new();
    while let Some(id) = pending.pop() {
        if !seen.insert(id) {
            continue;
        }
        match types.types[id.0 as usize].kind {
            TypeKind::Row { .. } => return true,
            TypeKind::Array { element, .. } => pending.push(element),
            TypeKind::Map { key, value } => pending.extend([key, value]),
            _ => (),
        }
    }
    false
}
