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
