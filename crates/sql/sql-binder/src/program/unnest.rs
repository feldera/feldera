//! Bind one constant ARRAY or MAP in the FROM clause.
use super::{
    BoundQuery, DeclarationTokens, QueryText, constant_operands, graph,
    table::{Aliases, TypeSpelling, identifier},
};
use crate::{Failure, Select, SelectItem, unsupported};
use feldera_sql_rel_model::{catalog::Name, program::Program, types::TypeKind};
use sqlparser_064::ast::{
    FunctionArg, FunctionArgExpr, TableAlias, TableFactor, WildcardAdditionalOptions,
};

pub(super) fn is_input(select: &Select) -> bool {
    matches!(select.from.as_slice(), [table] if matches!(&table.relation,
        TableFactor::Table { name, args: Some(_), .. }
        if crate::local_name(name).is_ok_and(|ident| ident.value.eq_ignore_ascii_case("UNNEST"))))
}

pub(super) fn bind(
    program: &mut Program,
    select: &Select,
    tokens: &DeclarationTokens,
    aliases: &Aliases,
) -> Result<BoundQuery, Failure> {
    crate::check_select_clauses(select, false)?;
    let table = &select.from[0];
    let TableFactor::Table {
        name: _,
        alias,
        args: Some(args),
        with_ordinality,
        with_hints,
        optimizer_hints,
        version: None,
        partitions,
        json_path: None,
        sample: None,
        index_directives,
        inheritance: None,
    } = &table.relation
    else {
        return Err(unsupported("unsupported UNNEST table modifiers"));
    };
    let [FunctionArg::Unnamed(FunctionArgExpr::Expr(collection))] = args.args.as_slice() else {
        return Err(unsupported("expected a single UNNEST collection"));
    };
    if args.settings.is_some()
        || !with_hints.is_empty()
        || !optimizer_hints.is_empty()
        || !partitions.is_empty()
        || !index_directives.is_empty()
        || !table.joins.is_empty()
        || alias.as_ref().is_some_and(|alias| alias.at.is_some())
        || select.distinct.is_some()
        || !matches!(select.projection.as_slice(), [SelectItem::Wildcard(options)] if *options == WildcardAdditionalOptions::default())
    {
        return Err(unsupported("expected SELECT * from a single UNNEST"));
    }
    let argument = constant_operands(
        program,
        std::iter::once(collection),
        tokens,
        aliases,
        super::array::Context::Unnest,
    )?
    .pop()
    .expect("bound one collection");
    let types = &program.table.type_table.types;
    let mut columns = match types[argument.ty.0 as usize].kind {
        TypeKind::Array { element, .. }
            if !matches!(types[element.0 as usize].kind, TypeKind::Row { .. }) =>
        {
            vec![("EXPR$0", element)]
        }
        TypeKind::Map { .. } if *with_ordinality => {
            return Err(unsupported(
                "UNNEST with ORDINALITY not supported for MAP values",
            ));
        }
        TypeKind::Map { key, value } => vec![("KEY", key), ("VALUE", value)],
        _ => {
            return Err(unsupported(
                "expected a scalar-element array or a map in UNNEST",
            ));
        }
    };
    if *with_ordinality {
        columns.push(("ORDINALITY", graph::integer_type(program)));
    }
    let table_name = alias
        .as_ref()
        .map(|alias| identifier(&alias.name))
        .unwrap_or_else(|| generated_name("EXPR$0"));
    let alias_columns = alias
        .as_ref()
        .map_or(&[][..], |alias| alias.columns.as_slice());
    let names: Vec<_> = if alias_columns.is_empty() {
        columns
            .iter()
            .map(|(name, _)| {
                if *name == "EXPR$0" {
                    table_name.clone()
                } else {
                    generated_name(name)
                }
            })
            .collect()
    } else {
        if alias_columns.len() != columns.len()
            || alias_columns.iter().any(|col| col.data_type.is_some())
        {
            return Err(unsupported("expected a column alias for each UNNEST field"));
        }
        alias_columns
            .iter()
            .map(|col| identifier(&col.name))
            .collect()
    };
    if matches!(names.as_slice(), [(key, _), (value, _)] if key.name == value.name) {
        return Err(unsupported("duplicate UNNEST column alias"));
    }
    let input_row = graph::insert_row(program, "EXPR$0", argument.ty);
    let input = program.table.relations;
    if argument.folded {
        graph::append_values(program, input_row, 1, vec![argument.root])?;
    } else {
        graph::append_project(program, input_row, vec![argument.root])?;
    }
    let row = graph::insert_row_fields(program, columns.iter().copied());
    let relation = graph::append_uncollect(program, input, row, *with_ordinality);
    let text = QueryText {
        pretty: query_text(
            true,
            &argument.display.pretty,
            *with_ordinality,
            alias.as_ref(),
            &table_name,
            &names,
        ),
        diagnostic: query_text(
            false,
            &argument.display.diagnostic,
            *with_ordinality,
            alias.as_ref(),
            &table_name,
            &names,
        ),
    };
    let fields = names
        .into_iter()
        .zip(columns)
        .map(|((mut name, _), (_, ty))| {
            name.quoted = name.name != name.name.to_lowercase();
            (name, ty)
        })
        .collect();
    Ok(BoundQuery {
        projection_history: Default::default(),
        warnings: Vec::new(),
        kind: "SELECT",
        fields,
        relation,
        text,
    })
}

fn generated_name(value: &str) -> (Name, TypeSpelling) {
    let name = Name {
        name: value.into(),
        quoted: true,
    };
    let spelling = TypeSpelling::identifier(&name);
    (name, spelling)
}

fn query_text(
    quoted: bool,
    argument: &str,
    with_ordinality: bool,
    alias: Option<&TableAlias>,
    table: &(Name, TypeSpelling),
    columns: &[(Name, TypeSpelling)],
) -> String {
    // Calcite expands the wildcard with resolved names. Its diagnostic
    // printer retains input quoting only on the explicit aliases after AS.
    let reference = |(name, spelling): &(Name, TypeSpelling)| {
        if quoted {
            spelling.spelling(true).to_owned()
        } else {
            name.name.clone()
        }
    };
    let qualifier = reference(table);
    let projection = columns
        .iter()
        .map(|column| format!("{qualifier}.{}", reference(column)))
        .collect::<Vec<_>>()
        .join(", ");
    let mut text = format!("SELECT {projection}\nFROM UNNEST({argument})");
    if with_ordinality {
        text.push_str(" WITH ORDINALITY");
    }
    if let Some(alias) = alias {
        text.push_str(" AS ");
        text.push_str(table.1.spelling(quoted));
        if !alias.columns.is_empty() {
            let names = columns
                .iter()
                .map(|(_, spelling)| spelling.spelling(quoted))
                .collect::<Vec<_>>();
            text.push_str(&format!(" ({})", names.join(", ")));
        }
    }
    text
}
