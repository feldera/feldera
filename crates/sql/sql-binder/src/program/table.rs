//! Bind projections over one plain user table.

mod aggregate;
mod arithmetic;
mod array_constructor;
mod array_filter;
mod array_item;
pub(super) use arithmetic::{Remainder, constant_infix};
mod attributes;
pub(super) mod closed;
mod coalesce;
mod compute;
mod constants;
pub(super) mod cte;
mod declarations;
pub(super) mod derived;
pub(super) mod exists;
mod filter;
mod functions;
mod grouping;
pub(super) mod join;
mod keys;
mod logic;
mod map_lookup;
mod membership;
pub(super) mod properties;
mod recursive;
mod scalar_call;
mod scope;
mod searched_case;
pub(super) use coalesce::constant as constant_coalesce;
use constants::apply_filtered_projection;
pub(super) use filter::comparison::constant as constant_comparison;
pub(super) use searched_case::constant as constant_case;
pub(super) mod sets;
pub(super) mod subquery;
mod timestamp_add;
mod types;
mod wildcard;
mod window;

pub(super) use declarations::{Aliases, identifier};
pub(super) use types::declare_type;
pub(super) use types::{TypeSpelling, bind_null_cast, located_null_cast_type, null_cast_type};

use super::{
    BoundQuery, QueryText, StatementText, append_boundary, append_schema, check_prelude, column,
    diagnostic_source, finish,
    graph::{
        ProjectInput, ProjectValue, TableOperand, append_table_filter, append_table_project,
        append_table_scan, append_values, insert_row_fields,
    },
    set_source,
    source::DeclarationTokens,
};
use crate::{
    Expr, Failure, SelectItem, Spanned, Statement as ParsedStatement, Submission, Upstream,
    map_table_columns, parse_submissions, projection_input, system_relation, unsupported,
    unsupported_niladic,
};
use feldera_sql_rel_model::{
    TypeId, ValidationLimits,
    catalog::Name,
    program::Program,
    relation_metadata::{Coordinates, Hint},
    statements::Statement,
};
use sqlparser_064::ast::{
    ColumnOption, GroupByExpr, Ident, SelectItemQualifiedWildcardKind, TableConstraint, TableFactor,
};
use std::collections::HashSet;

/// State shared by nested queries and successive views in one SQL program.
#[derive(Default)]
pub(super) struct QueryContext {
    pub(super) types: Aliases,
    pub(super) forward_views: std::collections::HashMap<String, u32>,
    next_anonymous: usize,
    pub(super) pruned_projects: bool,
    /// Branch nodes that set simplification can make unreachable.
    pub(super) set_branches: HashSet<u32>,
    /// Nodes made unreachable by a cardinality-based rewrite.
    pub(super) discarded_inputs: HashSet<u32>,
}

impl QueryContext {
    fn discard_subtree(&mut self, program: &Program, root: u32) {
        let mut pending = vec![root];
        while let Some(id) = pending.pop() {
            if self.discarded_inputs.insert(id) {
                pending.extend(&program.producers.relations[id as usize].inputs);
            }
        }
    }

    fn derived_alias(
        &mut self,
        alias: Option<&sqlparser_064::ast::TableAlias>,
    ) -> (Name, TypeSpelling) {
        if let Some(alias) = alias {
            return identifier(&alias.name);
        }
        let name = format!("EXPR${}", self.next_anonymous);
        self.next_anonymous += 1;
        let spelling = TypeSpelling {
            quoted: format!("`{name}`"),
            diagnostic: name.clone(),
        };
        (Name { name, quoted: true }, spelling)
    }
}

struct DeclaredColumn {
    name: Name,
    ty: TypeId,
    declaration: TypeSpelling,
    primary_key: bool,
    attributes: attributes::ColumnValues,
}

impl DeclaredColumn {
    fn sql(&self, quoted: bool) -> String {
        format!(
            "{} {}",
            TypeSpelling::identifier(&self.name).spelling(quoted),
            self.declaration.spelling(quoted)
        )
    }
}

/// A projected expression can retain its input to batch evaluation when a
/// sibling expression fails during constant folding.
pub(in crate::program) struct ProjectionExpression {
    pub(in crate::program) reduced: bool,
    pub(in crate::program) before_evaluation: Option<ProjectValue>,
    pub(in crate::program) evaluation_failed: bool,
    pub(in crate::program) expression: (ProjectValue, String, String),
}

impl ProjectionExpression {
    fn new(expression: (ProjectValue, String, String)) -> Self {
        Self {
            expression,
            reduced: false,
            before_evaluation: None,
            evaluation_failed: false,
        }
    }

    fn into_field(self, ordinal: usize, alias: Option<&Ident>) -> Projection {
        let (value, pretty, diagnostic) = self.expression;
        let mut field = Projection {
            reduced: self.reduced,
            before_evaluation: self.before_evaluation,
            evaluation_failed: self.evaluation_failed,
            alias: None,
            name: Name {
                name: format!("EXPR${ordinal}"),
                quoted: true,
            },
            value,
            pretty,
            diagnostic,
        };
        field.apply_alias(alias);
        field
    }
}

#[derive(Clone)]
struct Projection {
    /// Scalar reduction can invalidate the alias on an enclosing derived table.
    reduced: bool,
    before_evaluation: Option<ProjectValue>,
    evaluation_failed: bool,
    alias: Option<TypeSpelling>,
    name: Name,
    value: ProjectValue,
    pretty: String,
    diagnostic: String,
}

/// Construct a typed table and view without consuming Java user-statement IR.
pub fn bind_table_program(
    id: String,
    program: Program,
    submissions: &[Submission],
) -> Result<Program, Failure> {
    let many = submissions.iter().any(|s| s.many);
    let mut starts = Vec::new();
    let (parsed, sql) = parse_submissions(submissions, |loc| starts.push(loc))?;
    bind_parsed_table(id, program, &parsed, &starts, &sql, many)
}

pub(super) fn bind_parsed_table(
    id: String,
    mut program: Program,
    parsed: &[ParsedStatement],
    starts: &[crate::Location],
    sql: &str,
    many: bool,
) -> Result<Program, Failure> {
    check_prelude(&program)?;
    let lines: Vec<_> = feldera_sql_source::source_lines(sql).collect();
    let declarations = DeclarationTokens::split(sql, &lines, starts)?;
    if declarations.len() != parsed.len() {
        return Err(unsupported(
            "source declaration count differs from parsed statements",
        ));
    }
    set_source(&mut program, id, sql, many);
    let mut names = QueryContext {
        types: declarations::register(&mut program, parsed, &declarations)?,
        ..Default::default()
    };
    functions::register(&mut program, parsed, &declarations, &names.types)?;
    let policy = super::settings::register(&mut program, parsed, &declarations)?;
    let mut defaults = attributes::DefaultLiterals::new();
    for (parsed_statement, tokens) in parsed.iter().zip(&declarations) {
        if let ParsedStatement::CreateType(declaration) = parsed_statement {
            match &declaration.definition {
                feldera_sql_parser::TypeDefinition::Alias(ty)
                    if types::warns_on_unspecified_precision(ty) =>
                {
                    types::warn_decimal(&mut program, tokens.alias_type_position()?);
                }
                feldera_sql_parser::TypeDefinition::Struct(fields) => {
                    for field in fields {
                        if types::warns_on_unspecified_precision(&field.data_type) {
                            types::warn_decimal(
                                &mut program,
                                tokens.column_type_position(field.name.span)?,
                            );
                        }
                    }
                }
                _ => {}
            }
            continue;
        }
        if let ParsedStatement::DeclareRecursiveView { name, columns, .. } = parsed_statement {
            let (view, schema) =
                recursive::declare(&mut program, name, columns, tokens, &names.types)?;
            names.forward_views.insert(view, schema);
            continue;
        }
        let ParsedStatement::Upstream(statement) = parsed_statement else {
            return Err(unsupported("expected CREATE TABLE or CREATE VIEW"));
        };
        let bound = match statement.as_ref() {
            Upstream::Set(_) | Upstream::CreateFunction(_) => continue,
            Upstream::CreateTable(table) => {
                declare_table(&mut program, table, tokens, &names, &mut defaults, &policy)
            }
            Upstream::CreateView(view) => super::bind_view(&mut program, view, tokens, &mut names),
            Upstream::Insert(insert) => super::insert::bind(&mut program, insert, tokens),
            _ => {
                return Err(unsupported(
                    "expected a table, a view, or INSERT INTO ... VALUES",
                ));
            }
        };
        if let Err(mut failure) = bound {
            if failure.category == "outside_scope" && failure.span.is_none() {
                let pos = tokens.range()?;
                failure.span = Some([
                    pos.line.into(),
                    pos.column.into(),
                    pos.end_line.into(),
                    pos.end_column.into(),
                ]);
            }
            super::settings::apply(&mut program, &policy, Some(failure))?;
        }
    }
    recursive::unused_declarations(&mut program);
    super::settings::apply(&mut program, &policy, None)?;
    finish(program, &names)
}

struct TableColumn {
    name: Name,
    ty: TypeId,
}

fn declare_table(
    program: &mut Program,
    table: &sqlparser_064::ast::CreateTable,
    tokens: &DeclarationTokens,
    names: &QueryContext,
    defaults: &mut attributes::DefaultLiterals,
    policy: &feldera_sql_rel_model::diagnostics::WarningPolicy,
) -> Result<(), Failure> {
    super::literal::check_string_literals(&table.columns, tokens)?;
    let table_ident = crate::relation_ident(&table.name)?;
    let table_name = identifier(table_ident).0;
    // Generated from the same operator table as SqlToRelCompiler.functionExists.
    static CONFLICTS: std::sync::LazyLock<HashSet<&'static str>> =
        std::sync::LazyLock::new(|| include_str!("reserved_table_names.txt").lines().collect());
    if CONFLICTS.contains(table_name.name.as_str()) {
        let message = format!(
            "Table '{}' has the same name as a predefined function",
            table_name.name
        );
        let diagnostic = crate::projection_diagnostic(
            &program.table.type_table.sources[0].text,
            table_ident.span,
            crate::DiagnosticKind::ReservedName,
            &message,
        );
        return Err(Failure {
            category: "reserved_name",
            span: Some(crate::span(table_ident.span)),
            compiler_diagnostic: diagnostic.map(Box::new),
            related_diagnostics: Vec::new(),
            message,
            diagnostic_span: None,
        });
    }
    if system_relation(&table_name.name)
        || names.forward_views.contains_key(&table_name.name)
        || program
            .catalog
            .schemas
            .iter()
            .any(|schema| schema.name == table_name)
    {
        return Err(unsupported("table name already exists"));
    }
    let key = table_key(table)?;
    let mut unbound_key: HashSet<_> = key.iter().map(|key| key.name.as_str()).collect();
    let mut roots = Vec::new();
    let positions = tokens.column_ranges(&table.columns)?;
    let mut ranges = positions.iter();
    let position = tokens.range()?;
    let mut diagnostics =
        super::diagnostics::StatementDiagnostics::new(super::source_origin(&position));
    let columns = map_table_columns(table, false, |column, nullable| {
        if column.options.iter().any(|option| option.name.is_some()) {
            return Err(unsupported(
                "named column constraints are outside the table slice",
            ));
        }
        let column_name = identifier(&column.name).0;
        let inline_key = column
            .options
            .iter()
            .any(|opt| matches!(opt.option, ColumnOption::PrimaryKey(_)));
        if inline_key && !key.is_empty() {
            return Err(unsupported(
                "table declares both an inline and a table primary key",
            ));
        }
        let primary_key = inline_key || unbound_key.remove(column_name.name.as_str());
        let (ty, spelling) = declare_type(
            &mut program.table.type_table,
            &names.types,
            &column.data_type,
            nullable && !primary_key,
            ValidationLimits::default().depth,
        )?;
        if types::warns_on_unspecified_precision(&column.data_type) {
            // Calcite checks top-level column type specs for the whole batch
            // before lowering the first compiler-owned statement.
            let position = tokens.column_type_position(column.name.span)?;
            types::warn_decimal(program, position);
        }
        let range = ranges.next().expect("one range per table column");
        if primary_key {
            keys::check(
                &mut diagnostics,
                &program.table.type_table,
                ty,
                &column_name.name,
                nullable,
                program.context.options.language.lenient,
                &range.ty,
            )?;
        }
        let nullability = if nullable { "" } else { " NOT NULL" };
        let constraint = if inline_key { " PRIMARY KEY" } else { "" };
        let mut declaration = TypeSpelling::render(|quoted| {
            format!("{}{nullability}{constraint}", spelling.spelling(quoted))
        });
        let attributes = attributes::bind(
            program,
            column,
            ty,
            tokens,
            defaults,
            &mut roots,
            &mut declaration,
        )?;
        Ok(DeclaredColumn {
            name: column_name,
            ty,
            declaration,
            attributes,
            primary_key,
        })
    })?;
    if !unbound_key.is_empty() {
        return Err(unsupported("primary key references an undeclared column"));
    }
    if diagnostics.has_errors(policy) {
        return Err(diagnostics.failure(tokens.sql, "aborting."));
    }
    let key_span = tokens.table_key_span();
    let key_columns = columns
        .iter()
        .filter(|c| c.primary_key)
        .map(|c| (&c.name, c.ty));
    if let Some(warning) = super::equality::columns(
        &program.table.type_table,
        key_columns,
        "PRIMARY KEY",
        tokens,
        || match key_span {
            Some(span) => tokens.coordinates(span),
            None => columns
                .iter()
                .zip(&positions)
                .find(|(c, _)| c.primary_key)
                .map(|(_, pos)| pos.declaration.clone())
                .ok_or_else(|| unsupported("missing primary key declaration")),
        },
    )? {
        diagnostics.warning(warning);
    }
    let key_index = key_span.map(|span| {
        table
            .columns
            .partition_point(|col| col.name.span.start < span.start)
    });
    let mut table_source = render_table(position, &table_name, &columns, key_index, &key);
    let keys: Vec<_> = columns
        .iter()
        .filter(|c| c.primary_key)
        .map(|c| c.name.name.as_str())
        .collect();
    let properties = properties::bind(
        &table.table_options,
        tokens,
        feldera_sql_catalog::ConnectorTarget::Table(&keys),
        &table_name.name,
    )
    .map_err(|failure| diagnostics.before_failure(tokens.sql, failure))?;
    for warning in properties.warnings {
        diagnostics.warning(warning);
    }
    let mut invalid_defaults = columns
        .iter()
        .filter(|c| c.attributes.invalid_null_default)
        .peekable();
    if invalid_defaults.peek().is_some() {
        for field in invalid_defaults {
            diagnostics.push(
                "Illegal value",
                format!(
                    "Nullable default value assigned to non-null column '{}'",
                    field.name.name
                ),
                feldera_sql_rel_model::source::Origin::Absent {},
                false,
            );
        }
        return Err(diagnostics.failure(tokens.sql, "Stopping compilation due to errors"));
    }
    table_source.pretty.push_str(&properties.suffix);
    table_source.diagnostic.push_str(&properties.suffix);
    let table_columns = columns
        .iter()
        .zip(&positions)
        .enumerate()
        .map(|(index, (field, position))| {
            let text = field.sql(false);
            let mut col = column(
                field.name.clone(),
                index,
                field.ty,
                diagnostic_source(&position.declaration, &text),
            );
            col.primary_key = field.primary_key;
            col.default_value = field.attributes.default;
            col.lateness = field.attributes.lateness;
            col.default_position = position.default.as_ref().map(super::source_origin);
            col
        })
        .collect();
    let schema = append_schema(
        program,
        &table_name,
        table_source.description(),
        table_columns,
        properties.entries,
    )?;
    let values = program.catalog.schemas[schema as usize].values;
    program.expressions.value_uses[values as usize].roots = roots;
    append_boundary(program, &table_source);
    program
        .diagnostics
        .before
        .last_mut()
        .expect("table boundary")
        .messages = diagnostics.warnings();
    program.statements.push(Statement::CreateTable {
        source: table_source.source("CREATE_TABLE"),
        schema,
        name_diagnostic: diagnostic_source(
            &tokens.coordinates(table_ident.span)?,
            &table_name.name,
        ),
        name: table_name,
        foreign_keys: Vec::new(),
    });

    Ok(())
}

fn table_key(table: &sqlparser_064::ast::CreateTable) -> Result<Vec<Name>, Failure> {
    let key = match table.constraints.as_slice() {
        [] => return Ok(Vec::new()),
        [TableConstraint::PrimaryKey(key)] => key,
        _ => return Err(unsupported("expected a single table primary key")),
    };
    let mut seen = HashSet::new();
    key.columns
        .iter()
        .map(|column| match &column.column.expr {
            Expr::Identifier(ident) => {
                let name = identifier(ident).0;
                if !seen.insert(name.name.clone()) {
                    return Err(unsupported("duplicate primary key column"));
                }
                Ok(name)
            }
            _ => Err(unsupported("expected a primary key column name")),
        })
        .collect()
}

fn scan_hint(
    catalog_name: &str,
    factor: &TableFactor,
    tokens: &DeclarationTokens<'_>,
) -> Result<Hint, Failure> {
    let alias = match factor {
        TableFactor::Table {
            alias: Some(alias), ..
        } => alias.name.value.to_lowercase(),
        _ => catalog_name.to_owned(),
    };
    Ok(Hint {
        name: "alias".into(),
        position: tokens.coordinates(factor.span())?,
        inherit_path: vec![],
        list: vec![alias],
        options: vec![],
    })
}

fn resolve_table(
    program: &Program,
    select: &crate::Select,
) -> Result<(crate::TableInput, u32, Vec<TableColumn>), Failure> {
    let input =
        projection_input(select, false)?.ok_or_else(|| unsupported("expected a table in FROM"))?;
    let (schema, columns) = declared_columns(program, &input)?;
    Ok((input, schema, columns))
}

fn declared_columns(
    program: &Program,
    input: &crate::TableInput,
) -> Result<(u32, Vec<TableColumn>), Failure> {
    // A definition replaces the forward declaration for subsequent reads.
    let schema = program
        .statements
        .iter()
        .rev()
        .find_map(|statement| match statement {
            Statement::CreateView { name, schema, .. }
            | Statement::CreateTable { name, schema, .. }
            | Statement::DeclareView { name, schema, .. }
                if !system_relation(&input.name) && name.name == input.name =>
            {
                Some(*schema)
            }
            _ => None,
        })
        .ok_or_else(|| {
            unsupported(format!(
                "expected a declared relation in FROM, found {}",
                input.name
            ))
        })?;
    let relation = &program.catalog.schemas[schema as usize];
    let columns: Vec<_> = relation
        .columns
        .iter()
        .map(|col| TableColumn {
            // Calcite derives a query field's case sensitivity from its
            // resolved name. The table catalog retains the declaration's quotes.
            name: Name {
                name: col.name.name.clone(),
                quoted: col.name.name != col.name.name.to_lowercase(),
            },
            ty: col.ty,
        })
        .collect();
    Ok((schema, columns))
}

/// Derived queries still require additional level-dependent rewrites.
pub(super) fn supports_unoptimized_select(select: &crate::Select) -> bool {
    match select.from.as_slice() {
        [] => true,
        [input] if input.joins.is_empty() => {
            matches!(input.relation, TableFactor::Table { .. })
                || derived::has_derived_input(select) && !subquery::has_query_input(select)
        }
        [input] => {
            matches!(input.relation, TableFactor::Table { .. })
                && matches!(input.joins.as_slice(), [j] if matches!(j.relation, TableFactor::Table { .. }))
        }
        [left, right] => [left, right].iter().all(|input| {
            input.joins.is_empty() && matches!(input.relation, TableFactor::Table { .. })
        }),
        _ => false,
    }
}

fn bind_select(
    program: &mut Program,
    select: &crate::Select,
    tokens: &DeclarationTokens<'_>,
    casts: Option<&[sets::widen::ColumnCast]>,
    names: &mut QueryContext,
    depth: usize,
) -> Result<BoundQuery, Failure> {
    if aggregate::expressions::needed(select) {
        return aggregate::expressions::bind(program, select, tokens, names, depth);
    }
    crate::check_select_clauses(select, true)?;
    if select.selection.as_ref().is_some_and(membership::contains) {
        return membership::project(program, select, tokens, names, depth, casts);
    }
    let GroupByExpr::Expressions(groups, _) = &select.group_by else {
        return Err(unsupported("expected ordinary grouping expressions"));
    };
    let (input, schema, columns) = resolve_table(program, select)?;
    let columns = columns.as_slice();
    if let Some(window) = window::RowNumber::find(select)? {
        return window.bind(
            program,
            select,
            tokens,
            window::Input::Table {
                table: &input,
                schema,
            },
            columns,
            names,
        );
    }
    let copied_select = super::literal::has_supplementary_string(select);
    let references = ColumnReferences {
        written_only: copied_select,
        ..ColumnReferences::validated(columns, &input.qualifier)
    };
    let comparisons = |types: &feldera_sql_rel_model::TypeTable| {
        super::equality::comparisons(select, types, tokens, |expr| references.column_type(expr))
    };
    let report_expression_error = |failure: Failure, types: &feldera_sql_rel_model::TypeTable| {
        super::equality::validated_error(failure.with_compiler_diagnostic(tokens.sql, None), || {
            comparisons(types)
        })
    };
    let (aggregate, mut projection) =
        table_projection(program, select, groups, references, None, tokens)
            .map_err(|e| report_expression_error(e, &program.table.type_table))?;
    if let Some(casts) = casts {
        sets::widen::apply(program, &mut projection, casts, tokens, groups.is_empty())?;
    }
    let mut subquery_warnings = Vec::new();
    let selection = select
        .selection
        .as_ref()
        .map(|expression| {
            if let (Expr::Exists { subquery, negated }, parens) =
                super::without_parentheses(expression)
            {
                return exists::bind(
                    program,
                    subquery,
                    *negated,
                    parens,
                    references,
                    tokens,
                    &mut subquery_warnings,
                );
            }
            filter::bind_in_scope(program, expression, references, tokens)
                .map(exists::Selection::Scalar)
        })
        .transpose()
        .map_err(|e| report_expression_error(e, &program.table.type_table))?;
    let predicate = selection.as_ref().and_then(exists::Selection::scalar);
    let distinct = matches!(
        select.distinct,
        Some(sqlparser_064::ast::Distinct::Distinct)
    );
    let mut grouping = if aggregate.is_none() && (distinct || !groups.is_empty()) {
        Some(grouping::Grouping::bind(
            program,
            select,
            &projection,
            columns,
            &input.qualifier,
            tokens,
        )?)
    } else {
        None
    };
    let reductions = if aggregate.is_none()
        && grouping.is_none()
        && program.context.options.language.optimization_level >= 2
    {
        let types = &mut program.table.type_table;
        let fixed = constants::fixed_column(types, predicate);
        if fixed.is_some() || projection.iter().any(|p| p.evaluation_failed) {
            constants::reduce_projection(types, &mut projection, |i| {
                fixed
                    .as_ref()
                    .and_then(|(field, value)| (i == *field).then(|| value.clone()))
            })
        } else {
            Default::default()
        }
    } else {
        Default::default()
    };
    let scan_row = insert_row_fields(
        program,
        columns
            .iter()
            .map(|column| (column.name.name.as_str(), column.ty)),
    );
    let fields: Vec<_> = projection
        .iter()
        .map(|field| (field.name.clone(), field.value.ty()))
        .collect();
    let mut warnings = Vec::new();
    warnings.extend(super::equality::distinct(
        &program.table.type_table,
        select,
        &fields,
        tokens,
    )?);
    let view_row = super::projected_row(program, &fields);
    let scan_hint = scan_hint(
        &program.catalog.schemas[schema as usize].name.name,
        &select.from[0].relation,
        tokens,
    )?;
    let root = if let Some(exists::Selection::Join(join, _)) = &selection {
        if aggregate.is_some() || grouping.is_some() {
            return Err(unsupported("aggregate over a data-dependent EXISTS"));
        }
        let scan = append_table_scan(program, schema, scan_row, scan_hint)?;
        join.append(program, scan, columns, &input, &projection, view_row)?
    } else if let Some(aggregate) = &aggregate {
        let (root, scan_required) = aggregate.append(
            program,
            aggregate::AggregateInput::table(scan_row, columns.len()),
            view_row,
            &projection,
            predicate,
        )?;
        if scan_required {
            if let Some(filter::Predicate::Expression { value, .. }) = predicate {
                append_table_filter(program, scan_row, value);
            }
            append_table_scan(program, schema, scan_row, scan_hint)?;
        }
        root
    } else if matches!(
        predicate,
        Some(filter::Predicate::Constant { value: false, .. })
    ) {
        append_values(program, view_row, 0, Vec::new())?
    } else {
        let project = if let Some(grouping) = &mut grouping
            && !predicate.is_some_and(filter::Predicate::is_false_literal)
        {
            Some(grouping.append(
                program,
                aggregate::AggregateInput::table(scan_row, columns.len()),
                view_row,
                predicate,
            )?)
        } else {
            append_projection(program, scan_row, view_row, columns.len(), &projection)
        };
        let filter = match predicate {
            Some(filter::Predicate::Expression { value, .. }) => {
                Some(append_table_filter(program, scan_row, value))
            }
            _ => None,
        };
        let scan = append_table_scan(program, schema, scan_row, scan_hint)?;
        project.or(filter).unwrap_or(scan)
    };
    let mut view_source = render_table_query(
        select,
        &input,
        references,
        &projection,
        selection.as_ref().map(exists::Selection::render),
    )?;
    if let Some(grouping) = grouping {
        grouping.render(&mut view_source);
        warnings.extend(grouping.warnings);
    }
    if let Some(aggregate) = aggregate {
        aggregate.render_grouping(&mut view_source);
        warnings.extend(aggregate.warnings);
    }
    warnings.extend(comparisons(&program.table.type_table)?);
    warnings.extend(subquery_warnings);
    Ok(BoundQuery {
        projection_history: subquery::ProjectionHistory::for_table(
            program, root, projection, reductions,
        ),
        warnings,
        kind: "SELECT",
        text: view_source,
        fields,
        relation: root,
    })
}

fn table_projection(
    program: &mut Program,
    select: &crate::Select,
    groups: &[Expr],
    references: ColumnReferences<'_>,
    outer: Option<ColumnReferences<'_>>,
    tokens: &DeclarationTokens<'_>,
) -> Result<(Option<aggregate::BoundAggregate>, Vec<Projection>), Failure> {
    let mut aggregate =
        aggregate::BoundAggregate::bind(program, select, groups, references.scope, tokens)?;
    let fields = match &mut aggregate {
        Some(aggregate) => std::mem::take(&mut aggregate.projection),
        None => bind_projection_with_outer(program, &select.projection, references, outer, tokens)?,
    };
    Ok((aggregate, fields))
}

fn render_table_query(
    select: &crate::Select,
    input: &crate::TableInput,
    references: ColumnReferences<'_>,
    projection: &[Projection],
    predicate: Option<(&str, &str)>,
) -> Result<QueryText, Failure> {
    let rendered_projection = render_select_items(
        select,
        projection,
        references.scope.table()?.0,
        &input.qualifier,
        references.written_only,
    )?;
    let implicit_alias = matches!(
        &select.from[0].relation,
        TableFactor::Table { alias: None, .. }
    );
    let mut view_source = render_select(
        super::select_keyword(select),
        &input.name,
        (!references.written_only || !implicit_alias).then_some(input.qualifier.as_str()),
        rendered_projection,
    );
    if let Some((pretty, diagnostic)) = predicate {
        view_source.pretty.push_str(&format!("\nWHERE {pretty}"));
        view_source
            .diagnostic
            .push_str(&format!("\nWHERE {diagnostic}"));
    }
    Ok(view_source)
}

fn identity_projection(width: usize, fields: &[Projection]) -> bool {
    fields.len() == width && fields.iter().enumerate().all(|(i, field)|
        matches!(field.value, ProjectValue::Column(input) if input.field as usize == i))
}

fn append_projection(
    program: &mut Program,
    input: TypeId,
    output: TypeId,
    width: usize,
    fields: &[Projection],
) -> Option<u32> {
    if identity_projection(width, fields) {
        return None;
    }
    let relation = append_table_project(program, output, input, fields.iter().map(|p| &p.value));
    if fields.iter().any(|p| p.reduced) && !fields.iter().any(|p| p.evaluation_failed) {
        let roots = program.expressions.relation_uses[relation as usize]
            .roots
            .clone();
        super::array::replace_folded_constructors(program, &roots);
    }
    Some(relation)
}

/// Lookup always uses the table scope. Calcite's query copy for supplementary
/// literals retains only the qualifiers written in the SQL.
#[derive(Clone, Copy)]
pub(in crate::program) struct ColumnReferences<'a> {
    scope: scope::Scope<'a>,
    written_only: bool,
    // Validated SQL of grouped keys and aggregate calls used as scalar inputs.
    output_sql: Option<&'a [QueryText]>,
}

impl<'a> ColumnReferences<'a> {
    fn spelling(self) -> filter::QuerySpelling {
        if self.written_only {
            filter::QuerySpelling::Parsed
        } else {
            filter::QuerySpelling::Validated
        }
    }

    fn validated(columns: &'a [TableColumn], qualifier: &'a str) -> Self {
        Self::from_scope(scope::Scope::Table(columns, qualifier))
    }

    fn from_scope(scope: scope::Scope<'a>) -> Self {
        Self {
            scope,
            written_only: false,
            output_sql: None,
        }
    }

    /// Resolve simple names before validating a function's argument count or types.
    fn check_argument_names(
        self,
        args: &[&Expr],
        tokens: &DeclarationTokens,
    ) -> Result<(), Failure> {
        for arg in args {
            let (operand, _) = super::without_parentheses(arg);
            if let Expr::Identifier(name) = operand
                && unsupported_niladic(operand).is_none()
                && super::math::bare_pi(operand).is_none()
                && super::literal::Cell::parse(operand).is_err()
                && self.bind(operand).is_err()
            {
                return Err(tokens.compilation_error(
                    tokens.coordinates(name.span)?,
                    format!("Column '{}' not found in any table", name.value),
                ));
            }
        }
        Ok(())
    }

    fn column_type(self, expr: &Expr) -> Option<TypeId> {
        Some(self.scope.lookup(expr).ok()?.output)
    }

    /// A local qualifier hides an outer table of the same name, including
    /// when the named column does not exist in the local row.
    fn owns(self, reference: &ColumnRef<'_>) -> bool {
        match self.scope {
            scope::Scope::Table(columns, qualifier) => match reference.qualifier {
                Some(name) => crate::resolved_name(name) == qualifier,
                None => reference.ordinal(columns, qualifier).is_ok(),
            },
            scope::Scope::Join(fields, _) | scope::Scope::Correlated(fields, ..) => {
                match reference.qualifier {
                    Some(name) => fields
                        .iter()
                        .any(|f| f.qualifier == crate::resolved_name(name)),
                    None => fields
                        .iter()
                        .any(|f| f.column.name.name == crate::resolved_name(reference.column)),
                }
            }
        }
    }

    pub(in crate::program) fn bind(
        self,
        expr: &Expr,
    ) -> Result<(ProjectInput, String, String), Failure> {
        let expr = super::without_parentheses(expr).0;
        let reference = ColumnRef::parse(expr)?;
        let field = self.scope.lookup(expr)?;
        let column = field.column;
        let qualifier = if self.written_only && matches!(expr, Expr::Identifier(_)) {
            ""
        } else {
            field.qualifier
        };
        let (pretty, diagnostic) = match self.output_sql.and_then(|fields| fields.get(field.index))
        {
            Some(sql) => (sql.pretty.clone(), sql.diagnostic.clone()),
            None => reference.render(qualifier, &column.name.name),
        };
        Ok((
            ProjectInput {
                field: field.index as u32,
                ty: field.output,
            },
            pretty,
            diagnostic,
        ))
    }
}

fn bind_projection(
    program: &mut Program,
    items: &[SelectItem],
    references: ColumnReferences<'_>,
    tokens: &DeclarationTokens<'_>,
) -> Result<Vec<Projection>, Failure> {
    bind_projection_with_outer(program, items, references, None, tokens)
}

fn bind_projection_with_outer(
    program: &mut Program,
    items: &[SelectItem],
    references: ColumnReferences<'_>,
    outer: Option<ColumnReferences<'_>>,
    tokens: &DeclarationTokens<'_>,
) -> Result<Vec<Projection>, Failure> {
    let (columns, qualifier) = references.scope.table()?;
    let mut projection = Vec::new();
    let mut names = super::OutputNames::default();
    for item in items {
        let wildcard = match item {
            SelectItem::Wildcard(options) => Some(options),
            SelectItem::QualifiedWildcard(
                SelectItemQualifiedWildcardKind::ObjectName(name),
                options,
            ) if crate::resolved_name(crate::relation_ident(name)?) == qualifier => Some(options),
            _ => None,
        };
        if let Some(options) = wildcard {
            let expanded = wildcard::expand(columns, qualifier, options)?;
            for (ordinal, (column, expansion)) in columns.iter().zip(expanded).enumerate() {
                let mut field = match expansion {
                    wildcard::Expansion::Exclude => continue,
                    wildcard::Expansion::Input => {
                        column_projection(ordinal, column, qualifier, None)
                    }
                    wildcard::Expansion::Replace(expr) => {
                        let mut field = bind_field(
                            program,
                            expr,
                            None,
                            ColumnReferences::validated(columns, qualifier),
                            tokens,
                            projection.len(),
                        )?;
                        field.assign_output_name(column.name.clone());
                        field
                    }
                };
                if let Some(alias) = names.disambiguate(&field.name.name) {
                    field.assign_output_name(Name {
                        name: alias,
                        quoted: field.name.quoted,
                    });
                }
                projection.push(field);
            }
            continue;
        }

        let (expression, alias) = projection_item(item)?;
        // The wildcard always expands the local row. A named SELECT item
        // inside EXISTS can instead denote a column of the enclosing query.
        let scope = outer
            .filter(|_| {
                ColumnRef::parse(super::without_parentheses(expression).0)
                    .is_ok_and(|column| !references.owns(&column))
            })
            .unwrap_or(references);
        let field = bind_field(program, expression, alias, scope, tokens, projection.len())?;
        names.record(&field.name.name);
        projection.push(field);
    }
    Ok(projection)
}

pub(in crate::program) fn bind_operand(
    program: &mut Program,
    expression: &Expr,
    references: ColumnReferences,
    tokens: &DeclarationTokens<'_>,
) -> Result<ProjectionExpression, Failure> {
    references.check_argument_names(&[expression], tokens)?;
    let field = bind_field(program, expression, None, references, tokens, 0)?;
    Ok(ProjectionExpression {
        expression: (field.value, field.pretty, field.diagnostic),
        reduced: field.reduced,
        evaluation_failed: field.evaluation_failed,
        before_evaluation: field.before_evaluation,
    })
}

fn bind_field(
    program: &mut Program,
    expression: &Expr,
    alias: Option<&Ident>,
    references: ColumnReferences,
    tokens: &DeclarationTokens<'_>,
    ordinal: usize,
) -> Result<Projection, Failure> {
    let checkpoint = super::graph::BindingCheckpoint::new(program);
    let result = bind_table_field(program, expression, alias, references, tokens, ordinal);
    match result {
        Err(error) if error.category == "outside_scope" && closed::is_closed(expression) => {
            checkpoint.discard(program);
            closed::projection(
                program,
                expression,
                tokens,
                super::array::Context::Projection,
            )
            .map(|projection| projection.into_field(ordinal, alias))
        }
        result => result,
    }
}

fn bind_table_field(
    program: &mut Program,
    expression: &Expr,
    alias: Option<&Ident>,
    references: ColumnReferences,
    tokens: &DeclarationTokens<'_>,
    ordinal: usize,
) -> Result<Projection, Failure> {
    let (inner, enclosing) = super::without_parentheses(expression);
    if closed::is_scalar_keyword(inner) {
        return closed::projection(
            program,
            expression,
            tokens,
            super::array::Context::Projection,
        )
        .map(|projection| {
            projection.into_field(ordinal, alias.or_else(|| super::math::bare_pi(inner)))
        });
    }
    let field = match inner {
        Expr::Array(array) => {
            if closed::is_closed(inner)
                && let Some(bound) = closed::try_projection(program, expression, tokens)?
            {
                return Ok(bound.into_field(ordinal, alias));
            }
            let position = tokens.scalar_array_position(inner, enclosing)?;
            array_constructor::bind(program, position, array, references, tokens)?
                .into_field(ordinal, alias)
        }
        Expr::CompoundFieldAccess { .. }
        | Expr::Case { .. }
        | Expr::Cast { .. }
        | Expr::Ceil { .. }
        | Expr::Floor { .. }
        | Expr::Extract { .. }
        | Expr::IsDistinctFrom(..)
        | Expr::IsNotDistinctFrom(..)
        | Expr::IsNull(_)
        | Expr::IsNotNull(_)
        | Expr::IsTrue(_)
        | Expr::IsFalse(_)
        | Expr::IsNotTrue(_)
        | Expr::IsNotFalse(_)
        | Expr::Substring { .. }
        | Expr::Like { .. }
        | Expr::ILike { .. }
        | Expr::BinaryOp { .. }
        | Expr::Function(_)
        | Expr::TypedString(_)
        | Expr::Value(_)
        | Expr::UnaryOp { .. } => {
            if let Some(failure) = unsupported_niladic(inner) {
                return Err(failure);
            }
            compute::projection(program, expression, alias, references, tokens, ordinal)?
        }
        _ => {
            let (input, pretty, diagnostic) = references.bind(inner)?;
            let name = references
                .scope
                .field(input.field as usize)
                .column
                .name
                .clone();
            make_column_projection(input, name, pretty, diagnostic, alias)
        }
    };
    Ok(field)
}

fn projection_item(item: &SelectItem) -> Result<(&Expr, Option<&Ident>), Failure> {
    match item {
        SelectItem::UnnamedExpr(expression) => Ok((expression, None)),
        SelectItem::ExprWithAlias { expr, alias } => Ok((expr, Some(alias))),
        _ => Err(unsupported("expected a plain output name")),
    }
}

/// The validator qualifies a reference with its input name. Diagnostics
/// retain the quoting on each identifier that was present in the SQL.
struct ColumnRef<'a> {
    qualifier: Option<&'a Ident>,
    column: &'a Ident,
}

impl<'a> ColumnRef<'a> {
    fn parse(expr: &'a Expr) -> Result<Self, Failure> {
        let expr = super::without_parentheses(expr).0;
        if let Some(failure) = unsupported_niladic(expr) {
            return Err(failure);
        }
        if closed::is_scalar_keyword(expr) {
            return Err(unsupported(
                "expected a column reference, found a scalar keyword",
            ));
        }
        match expr {
            Expr::Identifier(column) => Ok(Self {
                qualifier: None,
                column,
            }),
            Expr::CompoundIdentifier(parts) => match parts.as_slice() {
                [qualifier, column] => Ok(Self {
                    qualifier: Some(qualifier),
                    column,
                }),
                _ => Err(unsupported("expected a column of the scanned table")),
            },
            _ => Err(unsupported("expected a direct column reference")),
        }
    }

    fn ordinal(&self, columns: &[TableColumn], qualifier: &str) -> Result<usize, Failure> {
        if self
            .qualifier
            .is_some_and(|prefix| crate::resolved_name(prefix) != qualifier)
        {
            return Err(unsupported("expected a column of the scanned table"));
        }
        let name = crate::resolved_name(self.column);
        columns
            .iter()
            .position(|field| field.name.name == name)
            .ok_or_else(|| unsupported("expected a column of the scanned table"))
    }

    fn render(&self, qualifier: &str, column: &str) -> (String, String) {
        let (pretty, diagnostic) = render_column(qualifier, column);
        if self.column.quote_style.is_none()
            && self.qualifier.is_none_or(|q| q.quote_style.is_none())
        {
            return (pretty, diagnostic);
        }
        let column = identifier(self.column).1.diagnostic;
        let diagnostic = if qualifier.is_empty() {
            column
        } else {
            let prefix = self
                .qualifier
                .map_or_else(|| qualifier.to_owned(), |q| identifier(q).1.diagnostic);
            format!("{prefix}.{column}")
        };
        (pretty, diagnostic)
    }
}

fn column_ordinal(expr: &Expr, columns: &[TableColumn], qualifier: &str) -> Result<usize, Failure> {
    ColumnRef::parse(expr)?.ordinal(columns, qualifier)
}

fn column_projection(
    ordinal: usize,
    column: &TableColumn,
    qualifier: &str,
    alias: Option<&Ident>,
) -> Projection {
    let (pretty, diagnostic) = render_column(qualifier, &column.name.name);
    let input = ProjectInput {
        field: ordinal as u32,
        ty: column.ty,
    };
    make_column_projection(input, column.name.clone(), pretty, diagnostic, alias)
}

fn make_column_projection(
    input: ProjectInput,
    name: Name,
    pretty: String,
    diagnostic: String,
    alias: Option<&Ident>,
) -> Projection {
    let mut result = Projection {
        reduced: false,
        before_evaluation: None,
        evaluation_failed: false,
        alias: None,
        name,
        value: ProjectValue::Column(input),
        pretty,
        diagnostic,
    };
    result.apply_alias(alias);
    result
}

pub(in crate::program) fn select_alias(alias: &Ident) -> (Name, TypeSpelling) {
    let (name, mut spelling) = identifier(alias);
    if alias.quote_style.is_none() && alias.value.eq_ignore_ascii_case("PI") {
        spelling = TypeSpelling {
            quoted: "PI".into(),
            diagnostic: "PI".into(),
        };
    }
    (name, spelling)
}

impl Projection {
    /// Calcite nests AS calls when a replacement's target name also needs disambiguation.
    fn assign_output_name(&mut self, name: Name) {
        if let Some(alias) = self.alias.take() {
            self.pretty.push_str(&format!(" AS {}", alias.quoted));
            self.diagnostic
                .push_str(&format!(" AS {}", alias.diagnostic));
        }
        self.alias = Some(TypeSpelling {
            quoted: format!("`{}`", name.name.replace('`', "``")),
            diagnostic: name.name.clone(),
        });
        self.name = name;
    }

    fn apply_alias(&mut self, alias: Option<&Ident>) {
        if let Some(alias) = alias {
            let (mut name, mut spelling) = select_alias(alias);
            // The MySQL-style string alias is rendered as bare text in diagnostics.
            if alias.quote_style == Some('\'') {
                spelling.diagnostic.clone_from(&name.name);
            }
            name.quoted = name.name != name.name.to_lowercase();
            self.name = name;
            self.alias = Some(spelling);
        }
    }
}

fn render_column(qualifier: &str, column: &str) -> (String, String) {
    if qualifier.is_empty() {
        return (
            format!("`{}`", column.replace('`', "``")),
            column.to_owned(),
        );
    }
    (
        format!(
            "`{}`.`{}`",
            qualifier.replace('`', "``"),
            column.replace('`', "``")
        ),
        format!("{qualifier}.{column}"),
    )
}

fn render_table(
    position: Coordinates,
    table: &Name,
    columns: &[DeclaredColumn],
    key_index: Option<usize>,
    key: &[Name],
) -> StatementText {
    let mut pretty = columns
        .iter()
        .map(|column| column.sql(true))
        .collect::<Vec<_>>();
    let mut diagnostic = columns
        .iter()
        .map(|column| column.sql(false))
        .collect::<Vec<_>>();
    if let Some(index) = key_index {
        let primary_key = |quoted| {
            let names = key
                .iter()
                .map(|name| TypeSpelling::identifier(name).spelling(quoted).to_owned())
                .collect::<Vec<_>>()
                .join(", ");
            format!("PRIMARY KEY ({names})")
        };
        pretty.insert(index, primary_key(true));
        diagnostic.insert(index, primary_key(false));
    }
    let pretty = pretty.join(", ");
    let diagnostic = diagnostic.join(", ");
    StatementText {
        position,
        pretty: format!(
            "CREATE TABLE {} ({pretty})",
            TypeSpelling::identifier(table).quoted
        ),
        diagnostic: format!(
            "CREATE TABLE {} ({diagnostic})",
            TypeSpelling::identifier(table).diagnostic
        ),
    }
}

fn render_select(
    keyword: &str,
    table: &str,
    table_alias: Option<&str>,
    projection: QueryText,
) -> QueryText {
    let mut pretty = format!("{keyword} {}\nFROM `schema`.`{table}`", projection.pretty);
    let mut diagnostic = format!("{keyword} {}\nFROM schema.{table}", projection.diagnostic);
    if let Some(alias) = table_alias {
        pretty.push_str(&format!(" AS `{alias}`"));
        diagnostic.push_str(&format!(" AS {alias}"));
    }
    QueryText { pretty, diagnostic }
}

fn render_select_items(
    select: &crate::Select,
    fields: &[Projection],
    columns: &[TableColumn],
    qualifier: &str,
    copied_select: bool,
) -> Result<QueryText, Failure> {
    if copied_select {
        return wildcard::written_projection(&select.projection, fields, columns, qualifier);
    }
    Ok(QueryText {
        pretty: render_projection(fields, true),
        diagnostic: render_projection(fields, false),
    })
}

fn render_projection(projection: &[Projection], quoted: bool) -> String {
    projection
        .iter()
        .map(|field| {
            let expression = if quoted {
                &field.pretty
            } else {
                &field.diagnostic
            };
            match &field.alias {
                Some(alias) => format!("{expression} AS {}", alias.spelling(quoted)),
                None => expression.clone(),
            }
        })
        .collect::<Vec<_>>()
        .join(", ")
}
