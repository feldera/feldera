//! Calcite accepts UTF-16 in SQL syntax and checks character literals before validation.

use crate::{DiagnosticKind, Failure, program::source::DeclarationTokens};
use sqlparser_064::{
    ast::{AccessExpr, Expr, Subscript, Value, ValueWithSpan, Visit, Visitor},
    tokenizer::Span,
};
use std::{collections::HashSet, ops::ControlFlow};

#[derive(Default)]
struct StringLiterals {
    field_names: HashSet<Span>,
}

impl Visitor for StringLiterals {
    type Break = (Span, u16);

    fn pre_visit_expr(&mut self, expr: &Expr) -> ControlFlow<Self::Break> {
        // Java leaves literal ITEM keys to field resolution.
        if let Expr::CompoundFieldAccess { access_chain, .. } = expr {
            for access in access_chain {
                if let AccessExpr::Subscript(Subscript::Index { index }) = access
                    && let Expr::Value(key) = super::super::without_parentheses(index).0
                    && matches!(key.value, Value::IllFormedStringLiteral(_))
                {
                    self.field_names.insert(key.span);
                }
            }
        }
        ControlFlow::Continue(())
    }

    fn pre_visit_value(&mut self, value: &ValueWithSpan) -> ControlFlow<Self::Break> {
        if let Value::IllFormedStringLiteral(text) = &value.value
            && !self.field_names.contains(&value.span)
            && let Some(error) =
                char::decode_utf16(text.units.iter().copied()).find_map(Result::err)
        {
            return ControlFlow::Break((value.span, error.unpaired_surrogate()));
        }
        ControlFlow::Continue(())
    }
}

pub(in crate::program) fn check_string_literals(
    expr: &impl Visit,
    tokens: &DeclarationTokens<'_>,
) -> Result<(), Failure> {
    if tokens.has_ill_formed_string()
        && let ControlFlow::Break((span, unit)) = expr.visit(&mut StringLiterals::default())
    {
        let message = format!("String literal contains the unpaired surrogate U+{unit:04X}");
        let diagnostic = crate::projection_diagnostic(
            tokens.sql,
            span,
            DiagnosticKind::InvalidStringLiteral,
            &message,
        );
        return Err(Failure {
            category: "invalid_string_literal",
            span: Some(crate::span(span)),
            compiler_diagnostic: diagnostic.map(Box::new),
            message,
            related_diagnostics: Vec::new(),
            diagnostic_span: None,
        });
    }
    Ok(())
}
