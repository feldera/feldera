//! Fuse a column projection over a literal VALUES constructor.
use super::{
    BoundQuery, DeclarationTokens, Failure, ProjectValue, QueryText, TableColumn, TypeSpelling,
    bind_projection, identifier, render_projection, unsupported,
};
use crate::{
    Select, SetExpr,
    program::{select_keyword, values},
};
use feldera_sql_rel_model::{TypeId, catalog::Name, program::Program};
use sqlparser_064::ast::{Distinct, TableAlias, TableFactor, TableWithJoins};
use std::collections::HashSet;

pub(in crate::program) fn has_derived_input(select: &Select) -> bool {
    matches!(
        select.from.as_slice(),
        [TableWithJoins {
            relation: TableFactor::Derived { .. },
            ..
        }]
    )
}

pub(super) struct ValuesQuery {
    pub rows: values::PreparedRows,
    pub fields: Vec<(Name, TypeId)>,
    pub text: QueryText,
}

impl ValuesQuery {
    pub fn append(self, program: &mut Program) -> Result<BoundQuery, Failure> {
        Ok(BoundQuery {
            rewritten_project: false,
            kind: "SELECT",
            text: self.text,
            fields: self.fields,
            warnings: Vec::new(),
            relation: self.rows.append(program)?,
        })
    }
}

pub(super) fn prepare(
    program: &mut Program,
    select: &Select,
    tokens: &DeclarationTokens<'_>,
    names: &mut super::QueryNames,
) -> Result<ValuesQuery, Failure> {
    crate::check_select_clauses(select, false)?;
    let [
        TableWithJoins {
            relation:
                TableFactor::Derived {
                    lateral: false,
                    subquery,
                    alias,
                    sample: None,
                },
            joins,
        },
    ] = select.from.as_slice()
    else {
        return Err(unsupported("expected one derived VALUES table"));
    };
    if !joins.is_empty() || matches!(select.distinct, Some(Distinct::Distinct)) {
        return Err(unsupported("joining or grouping a derived VALUES table"));
    }
    let SetExpr::Values(constructor) = crate::query_body(subquery)? else {
        return Err(unsupported("expected a derived VALUES table"));
    };
    let rows = values::parse_rows(constructor)?;
    let cells = rows
        .iter()
        .map(|row| row.iter().collect())
        .collect::<Vec<_>>();
    let mut input = values::column_types(program, &cells)?;
    if alias.as_ref().is_some_and(|a| a.at.is_some()) {
        return Err(unsupported("VALUES table with positional alias"));
    }
    let (qualifier, spelling) = names.derived_alias(alias.as_ref());
    let aliases = column_aliases(alias.as_ref(), &qualifier, &mut input)?;
    let columns = input
        .iter()
        .map(|(name, ty)| TableColumn {
            name: name.clone(),
            ty: *ty,
        })
        .collect::<Vec<_>>();
    let projection = bind_projection(
        program,
        &select.projection,
        super::ColumnReferences::validated(&columns, &qualifier.name),
        tokens,
    )?;
    let mut selected = Vec::with_capacity(projection.len());
    for field in &projection {
        let ProjectValue::Column(column) = &field.value else {
            return Err(unsupported("expected a column projection over VALUES"));
        };
        selected.push((column.field as usize, field.name.clone()));
    }
    let (bound, fields) =
        values::prepare(program, constructor, tokens, &cells, input, Some(&selected))?;
    if let values::PreparedRows::Relation(root) = bound {
        if alias.is_some()
            || !matches!(
                select.projection.as_slice(),
                [crate::SelectItem::Wildcard(_)]
            )
        {
            return Err(unsupported(
                "projected interval VALUES with column renaming",
            ));
        }
        let relation = &mut program.properties.relations[root as usize];
        if matches!(
            relation.fields,
            feldera_sql_rel_model::relation_properties::Properties::Set { .. }
        ) {
            relation
                .metadata
                .hints
                .push(feldera_sql_rel_model::relation_metadata::Hint {
                    name: "alias".into(),
                    position: tokens.relation_position(&select.from[0].relation)?,
                    inherit_path: Vec::new(),
                    list: vec![qualifier.name.clone()],
                    options: Vec::new(),
                });
        }
    }
    let render = |quoted| {
        let columns = render_projection(&projection, quoted);
        let constructor = values::render(&rows, quoted, |cell| cell.text.render(quoted));
        let qualifier = spelling.spelling(quoted);
        let mut text = format!(
            "{} {columns}\nFROM ({constructor}) AS {qualifier}",
            select_keyword(select)
        );
        if !aliases.is_empty() {
            let names = aliases
                .iter()
                .map(|alias| alias.spelling(quoted))
                .collect::<Vec<_>>();
            text.push_str(&format!(" ({})", names.join(", ")));
        }
        text
    };
    Ok(ValuesQuery {
        text: QueryText {
            pretty: render(true),
            diagnostic: render(false),
        },
        fields,
        rows: bound,
    })
}

fn column_aliases(
    alias: Option<&TableAlias>,
    qualifier: &Name,
    input: &mut [(Name, TypeId)],
) -> Result<Vec<TypeSpelling>, Failure> {
    let Some(alias) = alias else {
        return Ok(Vec::new());
    };
    if alias.columns.is_empty() {
        if let [(field, _)] = input {
            field.name.clone_from(&qualifier.name);
            field.quoted = field.name != field.name.to_lowercase();
        }
        return Ok(Vec::new());
    }
    if alias.columns.len() != input.len() {
        return Err(unsupported(
            "VALUES column alias count differs from its row width",
        ));
    }
    let mut seen = HashSet::new();
    let mut spellings = Vec::with_capacity(input.len());
    for ((field, _), alias) in input.iter_mut().zip(&alias.columns) {
        let (mut name, spelling) = identifier(&alias.name);
        if alias.data_type.is_some() || !seen.insert(name.name.clone()) {
            return Err(unsupported(
                "expected distinct untyped VALUES column aliases",
            ));
        }
        name.quoted = name.name != name.name.to_lowercase();
        *field = name;
        spellings.push(spelling);
    }
    Ok(spellings)
}
