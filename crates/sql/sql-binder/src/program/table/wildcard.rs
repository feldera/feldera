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

/// The validated row contains one field per expanded column. When Java copies
/// the query around a supplementary literal, its statement text still contains
/// the original wildcard, exclusions and replacements.
pub(super) fn written_projection(
    items: &[super::SelectItem],
    projection: &[super::Projection],
    columns: &[TableColumn],
    qualifier: &str,
) -> Result<super::QueryText, Failure> {
    use super::{SelectItem, SelectItemQualifiedWildcardKind};
    let mut remaining = projection;
    let mut pretty = Vec::with_capacity(items.len());
    let mut diagnostic = Vec::with_capacity(items.len());
    for item in items {
        let (prefix, options) = match item {
            SelectItem::Wildcard(options) => (None, options),
            SelectItem::QualifiedWildcard(
                SelectItemQualifiedWildcardKind::ObjectName(name),
                options,
            ) => (Some(name), options),
            _ => {
                let (field, rest) = remaining
                    .split_first()
                    .ok_or_else(|| unsupported("missing projected field"))?;
                let field = std::slice::from_ref(field);
                pretty.push(super::render_projection(field, true));
                diagnostic.push(super::render_projection(field, false));
                remaining = rest;
                continue;
            }
        };
        let expansion = expand(columns, qualifier, options)?;
        let retained: Vec<_> = expansion
            .iter()
            .enumerate()
            .filter_map(|(i, e)| (!matches!(e, Expansion::Exclude)).then_some(i))
            .collect();
        let (fields, rest) = remaining
            .split_at_checked(retained.len())
            .ok_or_else(|| unsupported("incomplete wildcard expansion"))?;
        remaining = rest;
        let render = |quoted| -> Result<String, Failure> {
            let name = |path: &ObjectName| {
                path.0
                    .iter()
                    .map(|part| {
                        let Identifier(id) = part else {
                            return Err(unsupported("expected an identifier in wildcard"));
                        };
                        Ok(super::identifier(id).1.spelling(quoted).to_owned())
                    })
                    .collect::<Result<Vec<_>, _>>()
                    .map(|parts| parts.join("."))
            };
            let mut text = match prefix {
                Some(prefix) => format!("{}.*", name(prefix)?),
                None => "*".into(),
            };
            if let Some(exclude) = &options.opt_exclude {
                let names = match exclude {
                    ExcludeSelectItem::Single(id) => std::slice::from_ref(id),
                    ExcludeSelectItem::Multiple(ids) => ids.as_slice(),
                };
                let excluded = names.iter().map(name).collect::<Result<Vec<_>, _>>()?;
                text.push_str(&format!(" EXCLUDE ({})", excluded.join(", ")));
            }
            if let Some(replace) = &options.opt_replace {
                let mut replacements = Vec::new();
                for entry in &replace.items {
                    let index = target(columns, qualifier, &entry.column_name, false)?;
                    let retained = retained
                        .binary_search(&index)
                        .map_err(|_| unsupported("excluded replacement target"))?;
                    let field = &fields[retained];
                    let expr = if quoted {
                        &field.pretty
                    } else {
                        &field.diagnostic
                    };
                    replacements.push(format!("{expr} AS {}", name(&entry.column_name)?));
                }
                text.push_str(&format!(" REPLACE ({})", replacements.join(", ")));
            }
            Ok(text)
        };
        pretty.push(render(true)?);
        diagnostic.push(render(false)?);
    }
    Ok(super::QueryText {
        pretty: pretty.join(", "),
        diagnostic: diagnostic.join(", "),
    })
}
