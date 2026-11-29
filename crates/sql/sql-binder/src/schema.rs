//! Public schema before optimization determines column usage.

use crate::{CompilationMode, CompilerDiagnostic, Engine, Failure, unsupported};
use feldera_sql_rel_model::{
    catalog::{Catalog, CatalogSchema},
    diagnostics::FrontendWarning,
    program::Program,
    source::Origin,
    statements::{Statement, ViewKind},
    types::TypeTable,
};
use serde_json::{Value, json};

/// Bind user SQL and describe the visible tables and views under the default
/// Gen-2 profile. C1a omits optimizer usage flags and default/lateness text.
pub fn preview_schema(sql: &str) -> Result<Value, Failure> {
    Engine::Gen2.batch().preview_schema(sql)
}

/// Bind once for an editor request and render frontend warnings against the
/// same source buffer as the schema.
pub fn preview_schema_and_diagnostics(
    sql: &str,
) -> Result<(Value, Vec<CompilerDiagnostic>), Failure> {
    Engine::Gen2.batch().preview_schema_and_diagnostics(sql)
}

impl CompilationMode<'_> {
    pub fn preview_schema(self, sql: &str) -> Result<Value, Failure> {
        bound_schema(&self.bind_sql("<schema>".into(), sql)?)
    }

    pub fn preview_schema_and_diagnostics(
        self,
        sql: &str,
    ) -> Result<(Value, Vec<CompilerDiagnostic>), Failure> {
        let program = self.bind_sql("<preview>".into(), sql)?;
        schema_and_diagnostics(&program)
    }
}

fn schema_and_diagnostics(program: &Program) -> Result<(Value, Vec<CompilerDiagnostic>), Failure> {
    let schema = bound_schema(program)?;
    let lines: Vec<_> = program
        .context
        .sources
        .lines
        .iter()
        .map(String::as_str)
        .collect();
    let mut warnings = Vec::new();
    let mut policy = feldera_sql_rel_model::diagnostics::WarningPolicy::default();
    for (statement, boundary) in program.statements.iter().zip(&program.diagnostics.before) {
        for message in &boundary.messages {
            warnings.push(render_warning(message, &lines, true)?);
        }
        if let Statement::SetOption { name, values, .. } = statement {
            policy.set(
                &name.name,
                program
                    .setting_value(&name.name, *values)
                    .map_err(unsupported)?
                    .enabled(),
            );
        }
        if let Some(warning) = statement_warning(
            statement,
            &program.catalog,
            &boundary.context,
            program.context.options.io.testing,
        )? && !policy.suppresses(&warning.category)
        {
            warnings.push(render_warning(&warning, &lines, true)?);
        }
    }
    for message in &program.diagnostics.after.messages {
        warnings.push(render_warning(message, &lines, true)?);
    }
    Ok((schema, warnings))
}

/// Warnings produced while translating a statement, after its S1 boundary.
pub(crate) fn statement_warning(
    statement: &Statement,
    catalog: &Catalog,
    context: &Origin,
    testing: bool,
) -> Result<Option<FrontendWarning>, Failure> {
    match statement {
        Statement::CreateTable { schema, .. } => {
            let schema = &catalog.schemas[*schema as usize];
            let properties = schema
                .table_properties()
                .map_err(|e| unsupported(e.message()))?;
            Ok(schema.connector_warning(&properties))
        }
        Statement::ModifyTable {
            source,
            insert: true,
            ..
        } if !testing => Ok(Some(
            feldera_sql_rel_model::literal_insert::ignored_warning(source, context),
        )),
        _ => Ok(None),
    }
}

pub(crate) fn render_warning(
    message: &feldera_sql_rel_model::diagnostics::FrontendWarning,
    lines: &[&str],
    warning: bool,
) -> Result<CompilerDiagnostic, Failure> {
    let [line, col, end_line, end_col] = message.range.coordinates();
    let range = feldera_sql_source::SourceRange {
        start_line_number: line as i32,
        start_column: col as i32,
        end_line_number: end_line as i32,
        end_column: end_col as i32,
    };
    CompilerDiagnostic::at(range, lines, warning, &message.category, &message.message)
        .map_err(unsupported)
}

fn bound_schema(program: &Program) -> Result<Value, Failure> {
    let types = &program.table.type_table;
    let mut inputs = Vec::new();
    let mut outputs = Vec::new();
    for statement in &program.statements {
        match statement {
            // The default optimizer removes the unused system inputs in these
            // programs. The error view itself is public.
            Statement::CreateTable { source, .. } if !source.visible => continue,
            Statement::CreateTable {
                schema,
                foreign_keys,
                ..
            } => {
                if !foreign_keys.is_empty() {
                    return Err(unsupported("schema preview for foreign keys"));
                }
                let schema = &program.catalog.schemas[*schema as usize];
                let mut table = relation(schema, types)?;
                table["materialized"] = schema
                    .table_properties()
                    .map_err(|err| unsupported(err.message()))?
                    .materialized
                    .into();
                let key = schema.primary_key();
                if !key.is_empty() {
                    table["primary_key"] = json!(key);
                }
                table["foreign_keys"] = json!([]);
                inputs.push(table);
            }
            Statement::CreateView {
                view_kind: ViewKind::Local,
                ..
            } => continue,
            Statement::CreateView {
                schema, view_kind, ..
            } => {
                let mut view = relation(&program.catalog.schemas[*schema as usize], types)?;
                view["materialized"] = (*view_kind == ViewKind::Materialized).into();
                outputs.push(view);
            }
            Statement::SetOption { .. }
            | Statement::ModifyTable { .. }
            | Statement::CreateType { .. } => continue,
            _ => return Err(unsupported("schema preview for this statement")),
        }
    }
    Ok(json!({"inputs":inputs, "outputs":outputs}))
}

fn relation(schema: &CatalogSchema, types: &TypeTable) -> Result<Value, Failure> {
    let fields = schema.columns.iter().map(|col| {
        let descriptor = types.column_type(col.ty).and_then(|ty| ty.descriptor())
            .ok_or_else(|| unsupported("schema preview for this column type"))?;
        Ok(json!({"name":col.name.name, "case_sensitive":col.name.quoted, "columntype":descriptor}))
    }).collect::<Result<Vec<_>,Failure>>()?;
    let mut metadata = json!({"name":schema.name.name, "case_sensitive":schema.name.quoted,
                              "fields":fields, "materialized":false});
    if let Some(properties) = schema.public_properties() {
        metadata["properties"] = properties;
    }
    Ok(metadata)
}
