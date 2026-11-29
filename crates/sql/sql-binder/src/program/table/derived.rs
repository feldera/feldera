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
    values_source: Option<feldera_sql_rel_model::relation_metadata::Hint>,
    pub fields: Vec<(Name, TypeId)>,
    pub text: QueryText,
}

impl ValuesQuery {
    pub fn append(self, program: &mut Program) -> Result<BoundQuery, Failure> {
        Ok(BoundQuery {
            projection_history: super::subquery::ProjectionHistory::from_values(self.values_source),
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
    names: &mut super::QueryContext,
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
    // A table alias alone exposes a one-column VALUES field under that
    // name, but the unreduced relation keeps its original physical name.
    let physical_name = match (&*input, alias) {
        ([(name, _)], Some(alias)) if alias.columns.is_empty() => Some(name.clone()),
        _ => None,
    };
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
    let selected = projection
        .iter()
        .map(|field| match field.value {
            ProjectValue::Column(column) => Some((column.field as usize, field.name.clone())),
            _ => None,
        })
        .collect::<Option<Vec<_>>>();
    let alias_hint = || -> Result<_, Failure> {
        Ok(feldera_sql_rel_model::relation_metadata::Hint {
            name: "alias".into(),
            position: tokens.relation_position(&select.from[0].relation)?,
            inherit_path: Vec::new(),
            list: vec![qualifier.name.clone()],
            options: Vec::new(),
        })
    };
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
    let text = QueryText {
        pretty: render(true),
        diagnostic: render(false),
    };
    let Some(selected) = selected else {
        let mut projection = projection;
        let fields = projection
            .iter()
            .map(|f| (f.name.clone(), f.value.ty()))
            .collect::<Vec<_>>();
        if let Some(name) = physical_name {
            input[0].0 = name;
        }
        let (rows, _) = values::prepare(program, constructor, tokens, &cells, input, None)?;
        let mut rows = rows.into_literals()?;
        rows.alias = Some(alias_hint()?);
        let input = rows.append(program)?;
        let output = crate::program::projected_row(program, &fields);
        let relation = super::subquery::values::project_or_append(
            program,
            input,
            output,
            &mut projection,
            names,
        )?;
        return Ok(ValuesQuery {
            rows: values::PreparedRows::Relation(relation),
            values_source: None,
            fields,
            text,
        });
    };
    let reduce = program.context.options.language.optimization_level >= 2;
    let (mut bound, fields) = if !reduce {
        // The validator renames the VALUES columns before conversion. At
        // levels 0 and 1 a nonidentity projection remains above this input.
        let fields = selected
            .iter()
            .map(|(i, name)| (name.clone(), input[*i].1))
            .collect::<Vec<_>>();
        if let Some(name) = physical_name {
            input[0].0 = name;
        }
        let (mut rows, _) =
            values::prepare(program, constructor, tokens, &cells, input, Some(&selected))?;
        if let values::PreparedRows::Literals(literals) = &mut rows {
            literals.alias = Some(alias_hint()?);
            literals.project(
                crate::program::projected_row(program, &fields),
                selected.iter().map(|(i, _)| *i).collect(),
            );
        }
        (rows, fields)
    } else {
        values::prepare(program, constructor, tokens, &cells, input, Some(&selected))?
    };
    if let values::PreparedRows::Relation(root) = bound {
        use feldera_sql_rel_model::relation_properties::Properties;
        let relation = &mut program.properties.relations[root as usize];
        if matches!(relation.fields, Properties::Project { .. })
            || matches!(relation.fields, Properties::Set { .. }) && aliases.is_empty()
        {
            relation.metadata.hints.push(alias_hint()?);
        }
    }
    let values_source = (reduce && super::identity_projection(columns.len(), &projection))
        .then(alias_hint)
        .transpose()?;
    if reduce
        && !super::identity_projection(columns.len(), &projection)
        && let values::PreparedRows::Literals(result) = &mut bound
    {
        result.folded_projection = Some(values::FoldedProjection {
            qualifier: qualifier.name,
            fields: columns.into_iter().map(|c| (c.name, c.ty)).collect(),
            cells: rows
                .into_iter()
                .flatten()
                .map(|c| (c.kind, c.value))
                .collect(),
            columns: selected.into_iter().map(|(i, _)| i).collect(),
        });
    }
    Ok(ValuesQuery {
        values_source,
        text,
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
