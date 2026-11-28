//! Resolve wildcard targets against the input row before binding replacements.
//! Replacements can refer to each other's original columns.

use super::{Failure, TableColumn, unsupported};
use sqlparser_064::ast::{
    ExcludeSelectItem, Expr, Ident, ObjectName, ObjectNamePart::Identifier,
    WildcardAdditionalOptions,
};

#[derive(Clone, Copy)]
pub(super) enum Expansion<'a> {
    Input,
    Exclude,
    Replace(&'a Expr),
}

pub(super) fn expand<'a>(
    columns: &[TableColumn],
    qualifier: &str,
    options: &'a WildcardAdditionalOptions,
) -> Result<Vec<Expansion<'a>>, Failure> {
    if options.opt_alias.is_some()
        || options.opt_ilike.is_some()
        || options.opt_except.is_some()
        || options.opt_rename.is_some()
    {
        return Err(unsupported("unsupported wildcard projection modifier"));
    }
    let mut fields = vec![Expansion::Input; columns.len()];
    if let Some(exclude) = &options.opt_exclude {
        let names = match exclude {
            ExcludeSelectItem::Single(name) => std::slice::from_ref(name),
            ExcludeSelectItem::Multiple(names) => names.as_slice(),
        };
        for name in names {
            let ordinal = target(columns, qualifier, name, true)?;
            fields[ordinal] = Expansion::Exclude;
        }
        if fields.iter().all(|f| matches!(f, Expansion::Exclude)) {
            return Err(unsupported("wildcard exclusion removes all input columns"));
        }
    }
    if let Some(replace) = &options.opt_replace {
        for item in &replace.items {
            let ordinal = target(columns, qualifier, &item.column_name, false)?;
            if !matches!(fields[ordinal], Expansion::Input) {
                return Err(unsupported("repeated wildcard replacement target"));
            }
            fields[ordinal] = Expansion::Replace(&item.expr);
        }
    }
    Ok(fields)
}

fn target(
    columns: &[TableColumn],
    qualifier: &str,
    name: &ObjectName,
    qualified: bool,
) -> Result<usize, Failure> {
    let matches = |id: &Ident, catalog_name: &str| {
        if id.quote_style.is_some() {
            id.value == catalog_name
        } else {
            id.value.to_lowercase() == catalog_name
        }
    };
    let id = match name.0.as_slice() {
        [Identifier(id)] => id,
        [Identifier(table), Identifier(id)] if qualified && matches(table, qualifier) => id,
        _ => return Err(unsupported("invalid wildcard target qualifier")),
    };
    columns
        .iter()
        .position(|c| matches(id, &c.name.name))
        .ok_or_else(|| unsupported(format!("unknown wildcard target {name}")))
}
