//! Bind one constant ARRAY or MAP in the FROM clause.
use super::{
    BoundQuery, DeclarationTokens, QueryText, constant_operands, graph,
    table::{Aliases, TypeSpelling, identifier},
};
use crate::{Failure, Select, SelectItem, unsupported};
use feldera_sql_rel_model::{TypeId, catalog::Name, program::Program, types::TypeKind};
use sqlparser_064::ast::{
    FunctionArg, FunctionArgExpr, TableAlias, TableFactor, WildcardAdditionalOptions,
};

pub(super) fn is_input(select: &Select) -> bool {
    matches!(select.from.as_slice(), [table] if is_unnest(&table.relation))
}
pub(super) fn is_unnest(factor: &TableFactor) -> bool {
    matches!(factor,
        TableFactor::Table { name, args: Some(_), .. }
        if crate::local_name(name).is_ok_and(|ident| ident.value.eq_ignore_ascii_case("UNNEST")))
}

pub(super) fn bind(
    program: &mut Program,
    select: &Select,
    tokens: &DeclarationTokens,
    aliases: &Aliases,
) -> Result<BoundQuery, Failure> {
    bind_as(program, select, tokens, aliases, None)
}

/// Coerce the one-column input of an IN subquery before duplicate elimination.
pub(super) fn bind_as(
    program: &mut Program,
    select: &Select,
    tokens: &DeclarationTokens,
    aliases: &Aliases,
    target: Option<feldera_sql_rel_model::TypeId>,
) -> Result<BoundQuery, Failure> {
    crate::check_select_clauses(select, false)?;
    let table = &select.from[0];
    if !table.joins.is_empty()
        || select.distinct.is_some()
        || !matches!(select.projection.as_slice(), [SelectItem::Wildcard(options)] if *options == WildcardAdditionalOptions::default())
    {
        return Err(unsupported("expected SELECT * from a single UNNEST"));
    }
    let source = Source::parse(&table.relation)?;
    let argument = constant_operands(
        program,
        std::iter::once(source.collection),
        tokens,
        aliases,
        super::array::Context::Unnest,
    )?
    .pop()
    .expect("bound one collection");
    let Fields {
        mut columns,
        table: table_name,
        names,
    } = source.fields(program, argument.ty)?;
    let input_row = graph::insert_row(program, "EXPR$0", argument.ty);
    let input = program.table.relations;
    if argument.folded {
        graph::append_values(program, input_row, 1, vec![argument.root])?;
    } else {
        graph::append_project(program, input_row, vec![argument.root])?;
    }
    let row = graph::insert_row_fields(program, columns.iter().copied());
    let mut relation = graph::append_uncollect(program, input, row, source.ordinality, 0..0, 0);
    let mut cast_type = None;
    if let Some(target) = target {
        let [(name, source)] = columns.as_mut_slice() else {
            return Err(unsupported("IN subquery requires one column"));
        };
        let types = &mut program.table.type_table;
        let from = &types.types[source.0 as usize];
        let to = &types.types[target.0 as usize];
        if from.kind != to.kind {
            if !matches!((&from.kind, &to.kind), (TypeKind::Integer {width:a,signed:true}, TypeKind::Integer {width:b,signed:true}) if a.bits() < b.bits())
            {
                return Err(unsupported("incompatible membership comparison types"));
            }
            let ty = graph::insert_type(
                types,
                feldera_sql_rel_model::types::SqlType {
                    nullable: from.nullable,
                    ..to.clone()
                },
            );
            let cast = graph::ProjectValue::Call {
                registry: crate::frel::CALCITE,
                key: "SqlStdOperatorTable.CAST",
                ty,
                arguments: vec![graph::TableOperand::Column(graph::ProjectInput {
                    field: 0,
                    ty: *source,
                })],
                position: feldera_sql_rel_model::expression_objects::ObjectPosition::Present {
                    position: tokens
                        .coordinates(sqlparser_064::ast::Spanned::span(&select.projection[0]))?,
                    internal: None,
                },
            };
            *source = ty;
            cast_type = Some(super::array::type_sql(types, ty, false)?);
            let result = graph::insert_row(program, name, ty);
            relation = graph::append_project_on(program, relation, row, result, [&cast]);
        }
    }
    let text = QueryText {
        pretty: query_text(
            true,
            &argument.display.pretty,
            source.ordinality,
            source.alias,
            &table_name,
            &names,
            cast_type.as_deref(),
        ),
        diagnostic: query_text(
            false,
            &argument.display.diagnostic,
            source.ordinality,
            source.alias,
            &table_name,
            &names,
            cast_type.as_deref(),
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

pub(super) struct Source<'a> {
    pub collection: &'a crate::Expr,
    pub ordinality: bool,
    pub alias: Option<&'a TableAlias>,
}
pub(super) struct Fields {
    pub columns: Vec<(&'static str, TypeId)>,
    pub table: (Name, TypeSpelling),
    pub names: Vec<(Name, TypeSpelling)>,
}
impl<'a> Source<'a> {
    pub fn parse(factor: &'a TableFactor) -> Result<Self, Failure> {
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
        } = factor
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
            || alias.as_ref().is_some_and(|alias| alias.at.is_some())
        {
            return Err(unsupported("unsupported UNNEST table modifiers"));
        }
        Ok(Self {
            collection,
            ordinality: *with_ordinality,
            alias: alias.as_ref(),
        })
    }
    pub fn fields(
        &self,
        program: &mut Program,
        collection_type: TypeId,
    ) -> Result<Fields, Failure> {
        let types = &program.table.type_table.types;
        let mut columns = match types[collection_type.0 as usize].kind {
            TypeKind::Array { element, .. }
                if !matches!(types[element.0 as usize].kind, TypeKind::Row { .. }) =>
            {
                vec![("EXPR$0", element)]
            }
            TypeKind::Map { .. } if self.ordinality => {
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
        if self.ordinality {
            columns.push(("ORDINALITY", graph::integer_type(program)));
        }
        let table_name = self
            .alias
            .as_ref()
            .map(|alias| identifier(&alias.name))
            .unwrap_or_else(|| generated_name("EXPR$0"));
        let alias_columns = self
            .alias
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
        Ok(Fields {
            columns,
            table: table_name,
            names,
        })
    }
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
    cast_type: Option<&str>,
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
        .map(|column| {
            let field = reference(column);
            let name = format!("{qualifier}.{field}");
            match cast_type {
                Some(ty) => format!("CAST({name} AS {ty}) AS {field}"),
                None => name,
            }
        })
        .collect::<Vec<_>>()
        .join(", ");
    format!(
        "SELECT {projection}\nFROM {}",
        from_sql(quoted, argument, with_ordinality, alias, table, columns)
    )
}
pub(super) fn from_sql(
    quoted: bool,
    argument: &str,
    with_ordinality: bool,
    alias: Option<&TableAlias>,
    table: &(Name, TypeSpelling),
    columns: &[(Name, TypeSpelling)],
) -> String {
    let mut text = format!("UNNEST({argument})");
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
