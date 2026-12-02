//! Assemble bounded S1 programs over the fixed compiler system prelude.

mod array;
mod collection_length;
mod date_diff;
mod diagnostics;
mod equality;
mod extract;
mod float_cast;
mod float_predicate;
mod graph;
mod implicit_cast;
mod insert;
mod integer_cast;
mod interval;
mod literal;
mod literal_type;
mod map;
mod map_lookup;
mod math;
mod names;
mod null_test;
mod numeric_cast;
mod order;
mod pattern;
mod rounding;
mod runtime_call;
mod safe_cast;
mod settings;
mod source;
mod split;
mod string_cast;
mod string_comparison;
mod string_scalar;
mod string_slice;
mod table;
mod text_function;
mod timestamp_diff;
mod truncation;
mod unnest;
mod values;
mod variant_cast;

pub use table::bind_table_program;

use super::{
    Failure, SelectItem, Statement as ParsedStatement, Submission, Upstream, parse_failure,
    unsupported,
};
use feldera_sql_rel_model::{
    TypeId,
    catalog::{CatalogSchema, Column, Name},
    compilation_context::{CompilerOptions, InputSource, SourceState},
    diagnostics::DiagnosticBoundary,
    expression_objects::ValueUse,
    input_uses::InputOwner,
    operators::DiagnosticSource,
    program::Program,
    relation_metadata::Coordinates,
    source::{Origin, Position, SourceId},
    statements::{RelRoot, ResultField, Statement, StatementSource, ViewKind},
};
use graph::{
    append_expression, append_project, append_values, insert_row_fields, reserve_environment,
};
use names::OutputNames;
use source::{DeclarationTokens, display_constant};

const USER: SourceId = SourceId(0);

/// Bind single-row constant views against an empty-user-source prelude.
/// The prelude supplies only compiler-generated statements and their context.
pub fn bind_constant_program(
    id: String,
    program: Program,
    submission: &Submission,
) -> Result<Program, Failure> {
    if submission.batch != 0 {
        return Err(unsupported("constant program requires one SQL batch"));
    }
    let sql = submission.sql.trim_end_matches('\n');
    let parsed = super::parse_feldera(sql).map_err(parse_failure)?;
    bind_parsed_constant(id, program, &parsed, sql, submission.many)
}

/// Execution target recorded in the bound program and its circuit checkpoint.
#[derive(Clone, Copy, Debug, Eq, PartialEq, serde::Deserialize, serde::Serialize)]
#[serde(rename_all = "lowercase")]
pub enum Engine {
    Classic,
    Gen2,
}

/// SQL compilation options carried through binding and circuit generation.
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub struct CompilationMode<'a> {
    pub engine: Engine,
    pub profile: SqlProfile,
    /// Calcite's SQL relational optimization level (0, 1 or 2).
    pub optimization_level: i32,
    /// Downgrade nullable primary keys and duplicate physical view columns to warnings.
    pub lenient: bool,
    pub workspace: Option<WorkspaceOutput<'a>>,
}

#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub enum SqlProfile {
    Batch,
    Incremental,
    /// The pipeline manager requests incremental circuits, all inputs, unordered output
    /// and structured diagnostics.
    Pipeline,
}

#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub struct WorkspaceOutput<'a> {
    pub crate_name: &'a str,
    pub runtime_path: &'a str,
}

/// Bind with the default Gen-2 system catalog.
pub fn bind_sql(id: String, source: &str) -> Result<Program, Failure> {
    Engine::Gen2.bind_sql(id, source)
}

pub fn bind_submissions(id: String, submissions: &[Submission]) -> Result<Program, Failure> {
    Engine::Gen2.bind_submissions(id, submissions)
}

impl Engine {
    /// Default compilation options for a nonincremental SQL batch.
    pub fn batch(self) -> CompilationMode<'static> {
        CompilationMode {
            engine: self,
            profile: SqlProfile::Batch,
            optimization_level: 2,
            lenient: false,
            workspace: None,
        }
    }

    /// Compile with the default, nonincremental profile for this engine.
    pub fn bind_sql(self, id: String, source: &str) -> Result<Program, Failure> {
        self.batch().bind_sql(id, source)
    }

    pub fn bind_submissions(
        self,
        id: String,
        submissions: &[Submission],
    ) -> Result<Program, Failure> {
        self.batch().bind_submissions(id, submissions)
    }
}

impl CompilationMode<'_> {
    /// Bind a file or the whole contents of standard input.
    pub fn bind_sql(self, id: String, source: &str) -> Result<Program, Failure> {
        bind_source(self.prelude()?, id, source)
    }

    /// Preserve per-call statement boundaries and source lines across a batch.
    pub fn bind_submissions(
        self,
        id: String,
        submissions: &[Submission],
    ) -> Result<Program, Failure> {
        bind_batch(self.prelude()?, id, submissions)
    }

    fn prelude(self) -> Result<Program, Failure> {
        let mut prelude = system_program()?;
        let options = &mut prelude.context.options;
        options.io.gen2 = self.engine == Engine::Gen2;
        options.language.optimization_level = self.optimization_level;
        options.language.lenient = self.lenient;
        options.language.incrementalize = self.profile != SqlProfile::Batch;
        if self.profile == SqlProfile::Pipeline {
            options.language.generate_input_for_every_table = true;
            options.language.ignore_order_by = true;
            options.io.emit_json_errors = true;
        }
        if let Some(workspace) = self.workspace {
            if self.engine != Engine::Classic
                || workspace.crate_name.is_empty()
                || workspace.runtime_path.is_empty()
            {
                return Err(unsupported(
                    "workspace output requires a classic engine, crate name and runtime path",
                ));
            }
            options.io.crates = workspace.crate_name.into();
            options.io.runtime_path = workspace.runtime_path.into();
        }
        Ok(prelude)
    }
}

fn system_program() -> Result<Program, Failure> {
    serde_json::from_str(include_str!("system_catalog.json"))
        .map_err(|e| unsupported(format!("invalid compiler system catalog: {e}")))
}

/// Bind a CLI input in a compiler host that supplies its effective options.
pub fn bind_sql_with_options(
    options: CompilerOptions,
    id: String,
    source: &str,
) -> Result<Program, Failure> {
    let mut prelude = system_program()?;
    prelude.context.options = options;
    bind_source(prelude, id, source)
}

fn bind_source(prelude: Program, id: String, source: &str) -> Result<Program, Failure> {
    let sql = source.trim_end_matches('\n');
    let mut starts = Vec::new();
    let statements = feldera_sql_parser::parse_at_with_starts(sql, 0, |loc| starts.push(loc))
        .map_err(parse_failure)?;
    bind_statements(prelude, id, &statements, &starts, sql, true)
}

/// Bind the original API submissions with the options captured for a runtime
/// test. The lowerer checks the supported S2 option profile before publication.
#[derive(serde::Deserialize)]
#[serde(deny_unknown_fields)]
pub struct RuntimeSubmissions {
    id: String,
    submissions: Vec<Submission>,
    options: CompilerOptions,
}

impl RuntimeSubmissions {
    pub fn bind(self) -> Result<Program, Failure> {
        let mut prelude = system_program()?;
        prelude.context.options = self.options;
        bind_batch(prelude, self.id, &self.submissions)
    }
}

fn bind_batch(
    prelude: Program,
    id: String,
    submissions: &[Submission],
) -> Result<Program, Failure> {
    let mut starts = Vec::new();
    let (statements, source) = super::parse_submissions(submissions, |loc| starts.push(loc))?;
    let mut program = bind_statements(
        prelude,
        id,
        &statements,
        &starts,
        &source,
        submissions.iter().any(|s| s.many),
    )?;
    // The API retains each submitted string verbatim in its whole-program buffer.
    // Its separate line index drops trailing empty lines from each append.
    let text = &mut program.context.sources.program;
    text.clear();
    for submission in submissions {
        text.push_str(&submission.sql);
        text.push('\n');
    }
    Ok(program)
}

fn bind_statements(
    prelude: Program,
    id: String,
    statements: &[ParsedStatement],
    starts: &[crate::Location],
    sql: &str,
    many: bool,
) -> Result<Program, Failure> {
    if !(0..=2).contains(&prelude.context.options.language.optimization_level) {
        return Err(unsupported("expected SQL optimization level 0, 1 or 2"));
    }
    match statements {
        [ParsedStatement::Upstream(statement)]
            if matches!(statement.as_ref(), Upstream::CreateView(_)) =>
        {
            bind_parsed_constant(id, prelude, statements, sql, many)
        }
        [ParsedStatement::Upstream(statement), ..]
            if matches!(
                statement.as_ref(),
                Upstream::CreateTable(_)
                    | Upstream::CreateView(_)
                    | Upstream::CreateFunction(_)
                    | Upstream::Set(_)
            ) =>
        {
            table::bind_parsed_table(id, prelude, statements, starts, sql, many)
        }
        [
            ParsedStatement::CreateType(_)
            | ParsedStatement::DeclareRecursiveView { .. }
            | ParsedStatement::CreateAggregate(_),
            ..,
        ] => table::bind_parsed_table(id, prelude, statements, starts, sql, many),
        _ => Err(unsupported(
            "expected a constant view or a table followed by a view",
        )),
    }
}

fn bind_parsed_constant(
    id: String,
    mut program: Program,
    parsed: &[ParsedStatement],
    sql: &str,
    many: bool,
) -> Result<Program, Failure> {
    check_prelude(&program)?;
    let lines: Vec<_> = feldera_sql_source::source_lines(sql).collect();
    let tokens = DeclarationTokens::single(sql, &lines)?;
    set_source(&mut program, id, sql, many);
    let [ParsedStatement::Upstream(statement)] = parsed else {
        return Err(unsupported("expected one constant view"));
    };
    let Upstream::CreateView(view) = statement.as_ref() else {
        return Err(unsupported("expected one constant view"));
    };
    let mut context = table::QueryContext::default();
    bind_view(&mut program, view, &tokens, &mut context)?;
    finish(program, &context)
}

fn bind_view(
    program: &mut Program,
    view: &sqlparser_064::ast::CreateView,
    tokens: &DeclarationTokens<'_>,
    names: &mut table::QueryContext,
) -> Result<(), Failure> {
    super::validate_plain_view(view)?;
    let declaration = ViewDeclaration::new(view, tokens)?;
    if super::system_relation(&declaration.name.name)
        || program
            .catalog
            .schemas
            .iter()
            .any(|schema| schema.name == declaration.name)
    {
        return Err(unsupported("view name already exists"));
    }
    literal::check_string_literals(view.query.as_ref(), tokens)?;
    let query = bind_query(program, &view.query, tokens, names, 0)?;
    declaration.validate_columns(
        view,
        &query,
        tokens,
        program.context.options.language.lenient,
    )?;
    if declaration.kind != ViewKind::Local
        && !program.context.options.language.unrestricted_io_types
        && query.fields.iter().any(|(_, id)| {
            matches!(
                program.table.type_table.types[id.0 as usize].kind,
                feldera_sql_rel_model::types::TypeKind::Interval { .. }
            )
        })
    {
        interval::validate_output(program, &declaration, &query, view, tokens)?;
    }
    if let Some(index) = names.forward_views.remove(&declaration.name.name) {
        let declared = &program.catalog.schemas[index as usize];
        if declared.columns.len() != query.fields.len()
            || query.fields.iter().enumerate().any(|(i, (name, ty))| {
                let column = &declared.columns[i];
                let inferred = &program.table.type_table.types[ty.0 as usize];
                let expected = &program.table.type_table.types[column.ty.0 as usize];
                declaration.columns.get(i).unwrap_or(name).name != column.name.name
                    || inferred.kind != expected.kind
                    || inferred.nullable && !expected.nullable
            })
        {
            return Err(unsupported(
                "recursive definition requires conversion to the declared row type",
            ));
        }
    }
    append_view(program, tokens.range()?, declaration, query)
}

fn bind_query(
    program: &mut Program,
    query: &crate::Query,
    tokens: &DeclarationTokens<'_>,
    names: &mut table::QueryContext,
    depth: usize,
) -> Result<BoundQuery, Failure> {
    if depth >= feldera_sql_rel_model::ValidationLimits::default().depth {
        return Err(unsupported("subquery exceeds the validation depth"));
    }
    let (with, body) = crate::query_parts(query)?;
    if let Some(with) = with {
        return table::cte::bind(program, with, body, tokens, names, depth + 1);
    }
    match body {
        crate::SetExpr::Values(rows) => values::query(program, rows, tokens),
        crate::SetExpr::Select(select) if select.from.is_empty() => {
            constant_select(program, select, tokens, &names.types)
        }
        crate::SetExpr::Select(select) if unnest::is_input(select) => {
            unnest::bind(program, select, tokens, &names.types)
        }
        crate::SetExpr::Select(select) if table::exists::projected::matches(select) => {
            table::exists::projected::bind(program, select, tokens, names, depth + 1)
        }
        crate::SetExpr::Select(select) if table::join::is_join(select) => {
            table::join::bind(program, select, tokens, names, depth + 1)
        }
        crate::SetExpr::Select(select) if table::subquery::has_query_input(select) => {
            table::subquery::bind_derived(program, select, tokens, names, depth + 1)
        }
        _ => table::sets::bind(program, body, tokens, names, depth, false),
    }
}

/// Calcite evaluates reducible operands in a single project as a batch.
fn batch_fold_fails(expr: &crate::Expr, scope: &crate::ColumnScope) -> bool {
    use crate::Expr;
    use feldera_sql_rel_model::operators::{ArrayReduction, CollectionLength};
    let inner = without_parentheses(expr).0;
    if let Some((_, arg)) = null_test::NullTest::parse(inner) {
        return batch_fold_fails(arg, scope);
    }
    if let Some((array, index)) = array::subscript(inner) {
        return array::item_prevents_fold(array, index, scope)
            || batch_fold_fails(array, scope)
            || batch_fold_fails(index, scope);
    }
    if let Expr::Array(array) = inner {
        return array.elem.iter().any(|arg| batch_fold_fails(arg, scope));
    }
    if let Expr::Map(map) = inner {
        return map.entries.iter().any(|entry| {
            batch_fold_fails(&entry.key, scope) || batch_fold_fails(&entry.value, scope)
        });
    }
    if let Some(arg) = variant_cast::operand_of_cast(inner) {
        return batch_fold_fails(arg, scope);
    }
    if let Expr::Function(call) = inner
        && let Ok((name, args)) = super::scalar_args(call)
        && name.eq_ignore_ascii_case("MAP_CONTAINS_KEY")
    {
        return args.iter().any(|arg| batch_fold_fails(arg, scope));
    }
    if let Expr::Function(call) = inner
        && let Ok((name, args)) = super::scalar_args(call)
        && let [arg] = args.as_slice()
        && {
            let name = name.to_ascii_uppercase();
            name == "ABS"
                || ArrayReduction::named(&name).is_some()
                || CollectionLength::named(&name).is_some()
        }
    {
        return batch_fold_fails(arg, scope);
    }
    table::Remainder::parse(inner).is_some_and(|op| op.prevents_batch_fold())
        || numeric_cast::overflows(inner)
        || truncation::fold_overflows(inner)
        || string_slice::fold_fails(inner)
        || text_function::date_fold_fails(inner)
        || matches!(inner, Expr::BinaryOp { .. })
            && super::bind(inner, scope, 0)
                .is_ok_and(|bound| super::constant::runtime_error(&bound))
}

fn constant_select(
    program: &mut Program,
    select: &crate::Select,
    tokens: &DeclarationTokens<'_>,
    aliases: &table::Aliases,
) -> Result<BoundQuery, Failure> {
    crate::check_select_clauses(select, false)?;
    let mut fields = Vec::new();
    let mut roots = Vec::new();
    let mut pretty = Vec::new();
    let mut diagnostic = Vec::new();
    let mut all_literals = true;
    let projections = select
        .projection
        .iter()
        .map(|item| match item {
            SelectItem::UnnamedExpr(expr) => Ok((expr, None)),
            SelectItem::ExprWithAlias { expr, alias } => Ok((expr, Some(alias))),
            _ => Err(unsupported("expected a scalar SELECT item")),
        })
        .collect::<Result<Vec<_>, _>>()?;
    let operands = constant_operands(
        program,
        projections.iter().map(|(expr, _)| *expr),
        tokens,
        aliases,
        array::Context::Projection,
    )?;
    for (index, ((expr, alias), operand)) in projections.into_iter().zip(operands).enumerate() {
        let ConstantOperand {
            root,
            ty,
            folded,
            mut display,
            ..
        } = operand;
        let field = match alias.or_else(|| math::bare_pi(expr)) {
            Some(ident) => projection_alias(ident, &mut display.pretty, &mut display.diagnostic),
            None => Name {
                name: format!("EXPR${index}"),
                quoted: true,
            },
        };
        all_literals &= folded;
        roots.push(root);
        fields.push((field, ty));
        pretty.push(display.pretty);
        diagnostic.push(display.diagnostic);
    }
    let keyword = select_keyword(select);
    let text = QueryText {
        pretty: format!("{keyword} {}", pretty.join(", ")),
        diagnostic: format!("{keyword} {}", diagnostic.join(", ")),
    };
    let row = projected_row(program, &fields);
    let warnings = equality::distinct(&program.table.type_table, select, &fields, tokens)?
        .into_iter()
        .collect();
    let relation = program.table.relations;
    if all_literals {
        append_values(program, row, 1, roots)?;
    } else {
        append_project(program, row, roots)?;
    }
    Ok(BoundQuery {
        projection_history: Default::default(),
        warnings,
        kind: "SELECT",
        fields,
        relation,
        text,
    })
}

fn constant_operands<'a>(
    program: &mut Program,
    expressions: impl Iterator<Item = &'a crate::Expr> + Clone,
    tokens: &DeclarationTokens<'_>,
    aliases: &table::Aliases,
    array_context: array::Context,
) -> Result<Vec<ConstantOperand>, Failure> {
    let columns = super::ColumnScope::constant(tokens.sql);
    let scope = ConstantScope {
        columns: &columns,
        tokens,
        aliases,
        array_context,
    };
    // The reference executor evaluates a project's reducible expressions in one
    // batch. A checked arithmetic failure leaves every candidate unreduced.
    let fold = program.context.options.language.optimization_level >= 2
        && !expressions
            .clone()
            .any(|expr| batch_fold_fails(expr, scope.columns));
    let failed = std::cell::Cell::new(false);
    let bind = |program: &mut Program, batch| {
        expressions
            .clone()
            .map(|expr| constant_operand(program, &scope, expr, batch))
            .collect::<Result<Vec<_>, _>>()
    };
    let operands = if fold {
        let checkpoint = graph::BindingCheckpoint::new(program);
        let operands = bind(program, ConstantFolding::Enabled(&failed));
        if failed.get() {
            checkpoint.discard(program);
            bind(program, ConstantFolding::Disabled)?
        } else {
            operands?
        }
    } else {
        bind(program, ConstantFolding::Disabled)?
    };
    if fold && !failed.get() && operands.iter().any(|operand| operand.reduction_changed) {
        let roots = operands
            .iter()
            .map(|operand| operand.root)
            .collect::<Vec<_>>();
        array::replace_folded_constructors(program, &roots);
    }
    Ok(operands)
}

/// Calcite evaluates a constant projection as one batch. A runtime error in
/// any reducible expression leaves the whole projection for execution.
#[derive(Clone, Copy)]
enum ConstantFolding<'a> {
    Disabled,
    Enabled(&'a std::cell::Cell<bool>),
}

struct ConstantOperand {
    root: feldera_sql_rel_model::expressions::ExprId,
    ty: TypeId,
    folded: bool,
    reduction_changed: bool,
    display: source::SqlDisplay,
}

#[derive(Clone, Copy)]
struct ConstantScope<'a> {
    columns: &'a super::ColumnScope<'a>,
    tokens: &'a DeclarationTokens<'a>,
    aliases: &'a table::Aliases,
    array_context: array::Context,
}

fn constant_operand(
    program: &mut Program,
    scope: &ConstantScope<'_>,
    expr: &super::Expr,
    batch: ConstantFolding<'_>,
) -> Result<ConstantOperand, Failure> {
    let (tokens, aliases) = (scope.tokens, scope.aliases);
    let fold = matches!(batch, ConstantFolding::Enabled(_));
    use sqlparser_064::ast::Spanned;
    if let Some(operand) = array::empty_cast::bind(program, aliases, expr, tokens)? {
        return Ok(operand);
    }
    if let Some(operand) = table::constant_case(program, scope, expr, batch)? {
        return Ok(operand);
    }
    if let Some(operand) = variant_cast::bind(program, tokens, expr, fold, |program, arg| {
        constant_operand(program, scope, arg, batch)
    })? {
        return Ok(operand);
    }
    if let Some(operand) = safe_cast::literal(program, tokens, expr, fold)? {
        return Ok(operand);
    }
    if let Some((ty, display)) = composite_null_cast(&mut program.table.type_table, aliases, expr)?
    {
        return Ok(ConstantOperand {
            root: graph::append_literal(
                program,
                ty,
                feldera_sql_rel_model::literals::LiteralValue::Null {},
            ),
            ty,
            folded: true,
            reduction_changed: false,
            display,
        });
    }
    if let Ok(cell) = literal::Cell::parse_projection(program, tokens, expr) {
        let folded = !cell.needs_non_bmp_wrapper();
        let (root, ty) = cell.emit(program, tokens, expr)?;
        // The validator canonicalizes UUID literals in SELECT. INSERT keeps
        // the spelling from its unvalidated VALUES clause.
        let display = match &cell.value {
            feldera_sql_rel_model::literals::LiteralValue::Uuid { bytes } => {
                source::SqlDisplay::atom(format!(
                    "UUID '{}'",
                    feldera_sql_rel_model::literals::uuid_to_text(*bytes)
                ))
            }
            _ => source::SqlDisplay::literal(&cell.text),
        };
        return Ok(ConstantOperand {
            root,
            ty,
            folded,
            reduction_changed: false,
            display,
        });
    }

    if let Some(operand) = float_cast::bind(program, tokens, expr, batch)? {
        return Ok(operand);
    }
    if numeric_cast::exact_projection(expr).is_some()
        && let Some(operand) = numeric_cast::literal_cast(program, expr, tokens, batch)?
    {
        return Ok(operand);
    }
    if let Some(operand) = integer_cast::unsigned_literal(program, tokens, expr)? {
        return Ok(operand);
    }
    if let Some(operand) = string_cast::projection(program, expr, tokens, batch)? {
        return Ok(operand);
    }
    if let Some(operand) = interval::bind(program, expr, tokens, fold)? {
        return Ok(operand);
    }
    if let Some(operand) = constant_call(program, scope, expr, batch)? {
        return Ok(operand);
    }
    let (bound, range, warning) =
        super::bind_projection_value(scope.columns, expr, expr.span(), fold)?;
    if warning.is_some() {
        return Err(unsupported(
            "constant program has unsupported frontend diagnostics",
        ));
    }
    let reduction_changed = matches!(bound.kind, super::ExpressionKind::FoldedLiteral { .. });
    let display = display_constant(expr)?;
    let fragment = super::frel::emit(scope.columns.sql, &bound, super::span(range), None)?;
    let (root, ty, folded) = append_expression(program, fragment)?;
    Ok(ConstantOperand {
        root,
        ty,
        folded,
        reduction_changed,
        display,
    })
}

/// Resolve a NULL cast that needs the program's collection types or type aliases.
fn composite_null_cast(
    types: &mut feldera_sql_rel_model::TypeTable,
    aliases: &table::Aliases,
    expr: &super::Expr,
) -> Result<Option<(feldera_sql_rel_model::TypeId, source::SqlDisplay)>, Failure> {
    if let super::Expr::Cast {
        kind,
        expr: inner,
        data_type,
        format: None,
    } = without_parentheses(expr).0
        && matches!(
            kind,
            sqlparser_064::ast::CastKind::Cast | sqlparser_064::ast::CastKind::DoubleColon
        )
        && literal::is_null_literal(inner)
        && matches!(
            data_type,
            super::DataType::Struct(..)
                | super::DataType::Map(..)
                | super::DataType::Array(..)
                | super::DataType::Custom(..)
        )
    {
        let (ty, spelling) = table::bind_null_cast(types, aliases, data_type)?;
        let text = literal::CellText::cast_null(
            spelling,
            *kind == sqlparser_064::ast::CastKind::DoubleColon,
        );
        return Ok(Some((ty, source::SqlDisplay::literal(&text))));
    }
    Ok(None)
}

pub(super) fn without_parentheses(mut expr: &super::Expr) -> (&super::Expr, usize) {
    let mut count = 0;
    while let super::Expr::Nested(inner) = expr {
        count += 1;
        expr = inner;
    }
    (expr, count)
}

fn constant_call(
    program: &mut Program,
    scope: &ConstantScope<'_>,
    expr: &super::Expr,
    batch: ConstantFolding<'_>,
) -> Result<Option<ConstantOperand>, Failure> {
    let (tokens, aliases) = (scope.tokens, scope.aliases);
    let fold = matches!(batch, ConstantFolding::Enabled(_));
    use super::{Expr, Spanned};
    use sqlparser_064::keywords::Keyword;
    let (expr, enclosing) = without_parentheses(expr);
    if let Some((array, index)) = array::subscript(expr) {
        let position = tokens
            .coordinates(tokens.parenthesized_span(tokens.literal_span(expr)?, enclosing)?)?;
        return array::item(program, array, index, position, fold, |program, arg| {
            if let Some(arithmetic) = table::constant_infix(program, tokens, arg, fold)? {
                return Ok(arithmetic);
            }
            constant_operand(program, scope, arg, batch)
        })
        .map(Some);
    }
    if let Some((test, arg)) = null_test::NullTest::parse(expr) {
        return test
            .bind_constant(program, arg, tokens, enclosing, |program| {
                constant_operand(program, scope, arg, batch)
            })
            .map(Some);
    }
    if let Some(remainder) = table::Remainder::parse(expr) {
        return remainder
            .bind_constant(program, tokens, enclosing, fold)
            .map(Some);
    }
    if let Some(comparison) = string_comparison::bind(program, expr, tokens, enclosing, fold)? {
        return Ok(Some(comparison));
    }
    if let Some(comparison) = table::constant_comparison(program, expr, tokens, enclosing, fold)? {
        return Ok(Some(comparison));
    }
    if let Expr::Extract { field, expr, .. } = expr {
        return extract::bind(program, tokens, field, expr, enclosing, fold).map(Some);
    }
    let round = |program: &mut Program, name: &str, arguments: &[&Expr], function| {
        if fold {
            rounding::fold(program, tokens, function, enclosing, name, arguments)
        } else {
            let position = tokens.call_position(function, enclosing)?;
            rounding::unreduced(program, name, arguments, position, |program, arg| {
                if let Some(value) =
                    numeric_cast::literal_cast(program, arg, tokens, ConstantFolding::Disabled)?
                {
                    return Ok(value);
                }
                constant_operand(program, scope, arg, ConstantFolding::Disabled)
            })
        }
    };
    if let Expr::Floor { expr: value, field } | Expr::Ceil { expr: value, field } = expr
        && matches!(
            field,
            sqlparser_064::ast::CeilFloorKind::DateTimeField(
                sqlparser_064::ast::DateTimeField::NoDateTime
            )
        )
    {
        let name = if matches!(expr, Expr::Floor { .. }) {
            "FLOOR"
        } else {
            "CEIL"
        };
        let keyword = tokens.prefix_keyword(
            value.span(),
            &[Keyword::CEIL, Keyword::CEILING, Keyword::FLOOR],
        )?;
        return round(program, name, &[value], keyword).map(Some);
    }
    if let Expr::RLike {
        expr: value,
        pattern,
        negated,
        regexp: false,
        escape_char: None,
    } = expr
    {
        return text_function::bind(
            program,
            text_function::Syntax::RlikePredicate { negated: *negated },
            &[value, pattern],
            tokens,
            tokens.infix_literal_position(value, pattern, enclosing)?,
            fold,
        )
        .map(Some);
    }
    if let Some(operand) = pattern::bind(program, expr, tokens, enclosing, fold)? {
        return Ok(Some(operand));
    }
    if let Expr::Map(map) = expr {
        let position = tokens.coordinates(tokens.parenthesized_span(expr.span(), enclosing)?)?;
        return map::bind(program, scope, map, position, batch).map(Some);
    }
    if let Expr::Array(array) = expr {
        let position = tokens.scalar_array_position(expr, enclosing)?;
        if array.elem.is_empty() && array.brackets.is_some() {
            return Err(tokens.compilation_error(position, "Require at least 1 argument".into()));
        }
        if let Ok(literals) = array::LiteralArray::parse_in(array, scope.array_context, fold) {
            return literals
                .projection(program, tokens, expr, enclosing, fold)
                .map(Some);
        }
        return array::computed(
            program,
            array,
            position,
            batch,
            scope.array_context,
            |program, index, arg| {
                if let Some(cast) = array::empty_cast::bind(program, aliases, arg, tokens)? {
                    return Ok(cast);
                }
                // Calcite derives the first element before propagating inferred
                // operand types into the remaining constructors.
                let array_context = if index == 0 {
                    scope.array_context.nested()
                } else {
                    scope.array_context
                };
                let element_scope = ConstantScope {
                    array_context,
                    ..*scope
                };
                constant_operand(program, &element_scope, arg, batch)
            },
        )
        .map(Some);
    }
    if let Some(slice) = string_slice::SliceSyntax::parse(expr) {
        return string_slice::bind(program, slice, tokens, enclosing, fold).map(Some);
    }
    use feldera_sql_rel_model::{expression_objects::ObjectPosition, operators::FloatMath};
    let math_call = |program: &mut Program, function, args: &[&Expr], position| {
        math::bind_math(program, function, args, position, batch, |program, arg| {
            constant_operand(program, scope, arg, batch)
        })
    };
    if let Some(id) = math::bare_pi(expr) {
        let position = ObjectPosition::Present {
            position: tokens.coordinates(tokens.parenthesized_span(id.span, enclosing)?)?,
            internal: None,
        };
        return math_call(program, FloatMath::PI, &[], position).map(Some);
    }
    let Expr::Function(function) = expr else {
        return Ok(None);
    };
    let (name, arguments) = super::scalar_args(function)?;
    let name = name.to_ascii_uppercase();
    if let Some(math) = FloatMath::named(&name) {
        let position = ObjectPosition::user(tokens.call_position(function.name.span(), enclosing)?);
        return math_call(program, math, &arguments, position).map(Some);
    }
    if matches!(name.as_str(), "ROUND" | "TRUNCATE" | "TRUNC") {
        return round(program, &name, &arguments, function.name.span()).map(Some);
    }
    if name == "CONCAT" && !fold {
        let position = tokens.call_position(function.name.span(), enclosing)?;
        return string_cast::unreduced_concat(program, &arguments, position, |program, arg| {
            constant_operand(program, scope, arg, batch)
        })
        .map(Some);
    }
    if matches!(name.as_str(), "CONCAT" | "CONCAT_WS") {
        return string_cast::concat(program, &name, &arguments, tokens, fold).map(Some);
    }
    if matches!(name.as_str(), "STARTSWITH" | "ENDSWITH") {
        return string_cast::affix(program, &name, &arguments, tokens, fold).map(Some);
    }
    if let Some(function) = string_scalar::Function::named(&name) {
        return function.bind(program, &name, &arguments, fold).map(Some);
    }
    let position = || tokens.call_position(function.name.span(), enclosing);
    if let Some(predicate) = feldera_sql_rel_model::operators::FloatPredicate::named(&name) {
        let &[arg] = arguments.as_slice() else {
            return Err(unsupported(format!("{name} expects one argument")));
        };
        let input =
            match float_predicate::argument(program, tokens, arg, function.name.span(), batch)? {
                Some(input) => input,
                None => constant_operand(program, scope, arg, batch)?,
            };
        return float_predicate::bind(program, predicate, input, position()?, fold).map(Some);
    }
    if name == "SPLIT" {
        return split::bind(program, &arguments, tokens, position()?, fold).map(Some);
    }
    if let Some(function) = feldera_sql_rel_model::operators::RuntimeFunction::named(&name) {
        return runtime_call::bind(
            function,
            program,
            &arguments,
            position()?,
            tokens,
            batch,
            |program, arg| {
                if function == feldera_sql_rel_model::operators::RuntimeFunction::FiniteOrNull
                    && let Some(value) = float_predicate::arithmetic(program, tokens, arg)?
                {
                    return Ok(value);
                }
                if function == feldera_sql_rel_model::operators::RuntimeFunction::Sequence
                    && let Some(cast) = numeric_cast::literal_cast(program, arg, tokens, batch)?
                {
                    return Ok(cast);
                }
                if let Some(cast) = array::empty_cast::bind(program, aliases, arg, tokens)? {
                    return Ok(cast);
                }
                constant_operand(program, scope, arg, batch)
            },
        )
        .map(Some);
    }
    if let Some(function) = feldera_sql_rel_model::operators::Truncation::named(&name) {
        return truncation::bind(program, tokens, function, &arguments, position()?, fold)
            .map(Some);
    }
    if let Some(function) = feldera_sql_rel_model::operators::TextFunction::named(&name) {
        return text_function::bind(
            program,
            text_function::Syntax::Function(function),
            &arguments,
            tokens,
            position()?,
            fold,
        )
        .map(Some);
    }
    if let Some(op) = feldera_sql_rel_model::operators::ArrayReduction::named(&name) {
        return array::reduction(
            program,
            op,
            &arguments,
            position()?,
            tokens,
            batch,
            |program, arg| {
                if let Some(cast) = array::empty_cast::bind(program, aliases, arg, tokens)? {
                    Ok(cast)
                } else {
                    constant_operand(program, scope, arg, batch)
                }
            },
        )
        .map(Some);
    }
    if name == "MAP_CONTAINS_KEY" {
        return map_lookup::bind(program, scope, &arguments, position()?, batch).map(Some);
    }
    if name == "COALESCE" {
        return table::constant_coalesce(program, scope, &arguments, position()?, batch).map(Some);
    }
    if name == "SORT_ARRAY" {
        return array::sort::bind(
            program,
            &arguments,
            tokens,
            position()?,
            fold,
            |program, arg| {
                if let Some(cast) = array::empty_cast::bind(program, aliases, arg, tokens)? {
                    return Ok(cast);
                }
                constant_operand(program, scope, arg, batch)
            },
        )
        .map(Some);
    }
    if let Some(function) = feldera_sql_rel_model::operators::CollectionLength::named(&name) {
        return collection_length::bind(program, scope, function, &arguments, position()?, batch)
            .map(Some);
    }
    if let Some(operation) = feldera_sql_rel_model::operators::ArrayTransform::named(&name) {
        return array::transform(operation, program, scope, &arguments, position()?, batch)
            .map(Some);
    }
    if name == "DATEDIFF" {
        return date_diff::bind(program, tokens, &arguments, position()?).map(Some);
    }
    if name == "TIMESTAMPDIFF" {
        return timestamp_diff::bind(program, tokens, &arguments, position()?).map(Some);
    }
    Ok(None)
}

fn check_prelude(program: &Program) -> Result<(), Failure> {
    program
        .validate(Default::default(), Default::default(), Default::default())
        .map_err(|error| unsupported(error.to_string()))?;
    if program
        .table
        .type_table
        .sources
        .first()
        .is_none_or(|source| !source.text.trim().is_empty())
        || program
            .statements
            .iter()
            .any(|statement| statement.source().visible)
    {
        return Err(unsupported("expected only the system prelude"));
    }
    Ok(())
}

fn set_source(program: &mut Program, id: String, sql: &str, many: bool) {
    program.table.type_table.sources[0].text = sql.into();
    program.id = id;
    program.context.input_source = if many {
        InputSource::Api
    } else {
        InputSource::None
    };
    program.context.sources = SourceState {
        file: None,
        program: format!("{sql}\n"),
        lines: sql.split('\n').map(str::to_owned).collect(),
    };
}

struct StatementText {
    position: Coordinates,
    pretty: String,
    diagnostic: String,
}

impl StatementText {
    fn source(self, kind: &str) -> StatementSource {
        StatementSource {
            source: USER,
            kind: kind.into(),
            visible: true,
            statement_text: self.pretty,
            diagnostic_text: self.diagnostic,
            position: self.position,
            position_internal: Some(false),
        }
    }

    fn description(&self) -> DiagnosticSource {
        diagnostic_source(&self.position, &self.diagnostic)
    }
}

fn diagnostic_source(position: &Coordinates, text: &str) -> DiagnosticSource {
    DiagnosticSource {
        origin: source_origin(position),
        text: text.into(),
        internal_text: text.into(),
        empty: false,
    }
}

fn source_origin(position: &Coordinates) -> Origin {
    Origin::Source {
        source: USER,
        start: Position {
            line: position.line,
            column: position.column,
        },
        end: Position {
            line: position.end_line,
            column: position.end_column,
        },
    }
}

fn append_schema(
    program: &mut Program,
    name: &Name,
    diagnostic: DiagnosticSource,
    columns: Vec<Column>,
    properties: Option<Vec<feldera_sql_rel_model::catalog::Property>>,
) -> Result<u32, Failure> {
    let value_environment =
        reserve_environment(program, |owner| matches!(owner, InputOwner::Constant {}))?;
    let values = program.expressions.value_uses.len() as u32;
    program.expressions.value_uses.push(ValueUse {
        environment: value_environment,
        roots: Vec::new(),
    });
    let schema = program.catalog.schemas.len() as u32;
    program.catalog.schemas.push(CatalogSchema {
        source: USER,
        name: name.clone(),
        diagnostic,
        values,
        columns,
        properties,
    });
    Ok(schema)
}

fn column(name: Name, index: usize, ty: TypeId, diagnostic: DiagnosticSource) -> Column {
    Column {
        name,
        index: index as u32,
        ty,
        diagnostic,
        primary_key: false,
        unused: false,
        lateness: None,
        default_value: None,
        default_position: None,
    }
}

struct ViewDeclaration {
    properties: table::properties::BoundProperties,
    name: Name,
    kind: ViewKind,
    columns: Vec<Name>,
}

impl ViewDeclaration {
    fn new(
        view: &sqlparser_064::ast::CreateView,
        tokens: &DeclarationTokens<'_>,
    ) -> Result<Self, Failure> {
        let kind = if view.local.is_some() {
            ViewKind::Local
        } else if view.materialized {
            ViewKind::Materialized
        } else {
            ViewKind::Standard
        };
        let name = table::identifier(super::relation_ident(&view.name)?).0;
        let mut columns = Vec::with_capacity(view.columns.len());
        for col in &view.columns {
            if col.data_type.is_some() || col.options.is_some() {
                return Err(unsupported("expected a view column name"));
            }
            columns.push(table::identifier(&col.name).0);
        }
        let properties = table::properties::bind(
            &view.options,
            tokens,
            match kind {
                ViewKind::Standard => feldera_sql_catalog::ConnectorTarget::View,
                ViewKind::Materialized => feldera_sql_catalog::ConnectorTarget::MaterializedView,
                ViewKind::Local => feldera_sql_catalog::ConnectorTarget::LocalView,
            },
            &name.name,
        )?;
        Ok(Self {
            properties,
            name,
            kind,
            columns,
        })
    }

    fn validate_columns(
        &self,
        view: &sqlparser_064::ast::CreateView,
        query: &BoundQuery,
        tokens: &DeclarationTokens<'_>,
        lenient: bool,
    ) -> Result<(), Failure> {
        use std::collections::{HashMap, HashSet};

        if self.columns.is_empty() {
            return Ok(());
        }
        let view_range =
            source_origin(&tokens.coordinates(super::relation_ident(&view.name)?.span)?);
        let mut diagnostics =
            diagnostics::StatementDiagnostics::new(source_origin(&tokens.range()?));
        if self.columns.len() != query.fields.len() {
            diagnostics.push(
                "Column count mismatch",
                format!(
                    "View '{}' specifies {} columns  but query computes {} columns",
                    self.name.name,
                    self.columns.len(),
                    query.fields.len()
                ),
                view_range,
                false,
            );
            return Err(diagnostics.failure(tokens.sql, "Stopping compilation due to errors"));
        }

        let mut declared = HashMap::new();
        let mut repeated = HashSet::new();
        let mut output = OutputNames::default();
        let mut reported_fields = HashSet::new();
        for ((col, ast), (field, _)) in self.columns.iter().zip(&view.columns).zip(&query.fields) {
            let span = ast.name.span;
            let name = col.name.as_str();
            let first = declared.entry(name).or_insert(span);
            if span != *first {
                diagnostics.push(
                    "Duplicate name",
                    format!("Column with name '{name}' already defined"),
                    source_origin(&tokens.coordinates(span)?),
                    false,
                );
                if repeated.insert(name) {
                    diagnostics.push(
                        "Duplicate name",
                        "Previous definition".into(),
                        source_origin(&tokens.coordinates(*first)?),
                        false,
                    );
                }
            }
            if output.disambiguate_with_separator(name, "_").is_some()
                && reported_fields.insert(&field.name)
            {
                let explanation = if lenient {
                    "Some columns will be renamed in the produced output."
                } else {
                    "You can allow this behavior using the --lenient compiler flag"
                };
                diagnostics.push(
                    "Duplicate column",
                    format!(
                        "View '{}' contains two columns with the same name '{}'\n{explanation}",
                        self.name.name, field.name
                    ),
                    view_range.clone(),
                    lenient,
                );
            }
        }
        if !repeated.is_empty() {
            return Err(diagnostics.failure(tokens.sql, "Stopping compilation due to errors"));
        }
        Ok(())
    }

    fn sql(&self, quoted: bool) -> String {
        let render = |name: &Name| {
            table::TypeSpelling::identifier(name)
                .spelling(quoted)
                .to_owned()
        };
        let mut header = format!("{} {}", self.kind.create_sql(), render(&self.name));
        if !self.columns.is_empty() {
            let columns = self
                .columns
                .iter()
                .map(render)
                .collect::<Vec<_>>()
                .join(", ");
            header.push_str(&format!(" ({columns})"));
        }
        header.push_str(&self.properties.suffix);
        header
    }
}

/// The statement keeps the alias quotes. Calcite derives the result field's
/// case sensitivity separately, from the resolved spelling.
fn projection_alias(
    ident: &sqlparser_064::ast::Ident,
    pretty: &mut String,
    diagnostic: &mut String,
) -> Name {
    let (mut name, spelling) = table::select_alias(ident);
    pretty.push_str(" AS ");
    pretty.push_str(spelling.spelling(true));
    diagnostic.push_str(" AS ");
    diagnostic.push_str(spelling.spelling(false));
    name.quoted = name.name != name.name.to_lowercase();
    name
}

fn select_keyword(select: &crate::Select) -> &'static str {
    use sqlparser_064::ast::Distinct;
    match select.distinct {
        Some(Distinct::Distinct) => "SELECT DISTINCT",
        Some(Distinct::All) => "SELECT ALL",
        Some(Distinct::On(_)) => unreachable!("DISTINCT ON rejected by clause validation"),
        None => "SELECT",
    }
}

struct QueryText {
    pretty: String,
    diagnostic: String,
}

struct BoundQuery {
    projection_history: table::subquery::ProjectionHistory,
    warnings: Vec<feldera_sql_rel_model::diagnostics::FrontendWarning>,
    kind: &'static str,
    fields: Vec<(Name, TypeId)>,
    relation: u32,
    text: QueryText,
}

/// Project and Values operators require distinct field names. The validated
/// SELECT row, stored separately in the view root, retains duplicate aliases.
fn projected_row(program: &mut Program, fields: &[(Name, TypeId)]) -> TypeId {
    let mut names = OutputNames::default();
    insert_row_fields(
        program,
        fields.iter().map(|(name, ty)| {
            let field = names
                .disambiguate(&name.name)
                .unwrap_or_else(|| name.name.clone());
            (field, *ty)
        }),
    )
}

fn append_view(
    program: &mut Program,
    position: Coordinates,
    declaration: ViewDeclaration,
    query: BoundQuery,
) -> Result<(), Failure> {
    let BoundQuery {
        mut projection_history,
        warnings,
        kind,
        fields,
        relation,
        text,
    } = query;
    projection_history.attach(program, relation);
    let statement = StatementText {
        position,
        pretty: format!("{} AS\n{}", declaration.sql(true), text.pretty),
        diagnostic: format!("{} AS\n{}", declaration.sql(false), text.diagnostic),
    };
    let ViewDeclaration {
        properties,
        name,
        kind: view_kind,
        columns,
    } = declaration;
    let row = insert_row_fields(
        program,
        fields.iter().map(|(name, ty)| (name.name.as_str(), *ty)),
    );
    let mut names = OutputNames::default();
    let diagnostic = statement.description();
    let schema = append_schema(
        program,
        &name,
        diagnostic.clone(),
        fields
            .iter()
            .enumerate()
            .map(|(index, (field, ty))| {
                let mut name = columns.get(index).unwrap_or(field).clone();
                if let Some(unique) = names.disambiguate(&name.name) {
                    name.name = unique;
                }
                column(name, index, *ty, diagnostic.clone())
            })
            .collect(),
        properties.entries,
    )?;
    program.producers.roots.push(relation);
    let mut messages = properties.warnings;
    messages.extend(warnings);
    program.diagnostics.before.push(DiagnosticBoundary {
        context: source_origin(&statement.position),
        messages,
    });
    program.statements.push(Statement::CreateView {
        source: statement.source("CREATE_VIEW"),
        schema,
        name,
        view_kind,
        emit_final: -1,
        root: RelRoot {
            relation,
            validated_type: row,
            kind: kind.into(),
            fields: fields
                .into_iter()
                .enumerate()
                .map(|(index, (field, _))| ResultField {
                    index: index as u32,
                    name: field.name,
                })
                .collect(),
            collation: Vec::new(),
            hints: Vec::new(),
        },
    });
    Ok(())
}

fn append_boundary(program: &mut Program, statement: &StatementText) {
    program.diagnostics.before.push(DiagnosticBoundary {
        context: source_origin(&statement.position),
        messages: Vec::new(),
    });
}

fn finish(mut program: Program, context: &table::QueryContext) -> Result<Program, Failure> {
    order::number_relations(&mut program, context)?;
    program
        .validate_compiler_output()
        .map_err(|error| unsupported(error.to_string()))?;
    Ok(program)
}
