//! Lower catalog declarations and relational expressions from a bound SQL program.
//! The initial circuit contains only compiler-owned operators. Each user table
//! is built from its validated S1 schema, statement and original source spans.

#![forbid(unsafe_code)]

mod closure;
mod filter;
mod functions;
mod grouping;
mod integer;
mod join;
mod origin_order;
mod plan;
mod projection;
mod select_sql;
mod set;
mod settings;
mod source_table;
mod system;
mod uncollect;
mod values;
mod view;
mod window;

pub use plan::query_plan;

use feldera_sql_ir::{timing, Circuit};
use feldera_sql_rel_model::{
    diagnostics::DiagnosticBoundary, program::Program, statements::Statement,
};
use serde::{ser::SerializeMap, Serialize, Serializer};
use serde_json::Value;
use std::fmt;

#[derive(Debug)]
pub struct Error(String);

impl fmt::Display for Error {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str(&self.0)
    }
}

impl std::error::Error for Error {}

impl From<feldera_sql_ir::Error> for Error {
    fn from(error: feldera_sql_ir::Error) -> Self {
        Self(error.to_string())
    }
}

/// A SQL invocation supplies the filename used by the direct compiler.
/// Detached lowering preserves the source identity carried by the S1 context.
pub enum Input<'a> {
    Sql(Option<&'a str>),
    Checkpoint,
}

/// Lower a bound program to the circuit the optimizer consumes at S2.
pub fn lower_program(
    program: &Program,
    input: Input<'_>,
    producer: &str,
    runtime: &str,
) -> Result<Value, Error> {
    Ok(lower_to_circuit(program, input, producer, runtime)?.into_checkpoint())
}

/// The optimizer consumes the arena directly. Checkpoint consumers can serialize
/// the same graph while retaining the original field order and definition sites.
pub struct LoweredProgram {
    pub circuit: Circuit,
    envelope: Value,
    warning_policy: feldera_sql_rel_model::diagnostics::WarningPolicy,
}

impl LoweredProgram {
    /// Keep the SQL plan, source lines and diagnostics for public artifact emission.
    pub fn into_parts(self) -> (Circuit, Value) {
        (self.circuit, self.envelope)
    }

    /// Keep the bound SQL warning settings for diagnostics issued by the optimizer.
    pub fn into_emission_parts(
        self,
    ) -> (
        Circuit,
        Value,
        feldera_sql_rel_model::diagnostics::WarningPolicy,
    ) {
        (self.circuit, self.envelope, self.warning_policy)
    }

    /// Pass the circuit and fresh-name counter to an in-process optimizer.
    /// The checkpoint metadata can be released before that optimizer starts.
    pub fn into_circuit(self) -> (Circuit, u64) {
        let next = self.envelope["next_generated_name"]
            .as_u64()
            .expect("lowered name counter");
        (self.circuit, next)
    }

    fn into_checkpoint(mut self) -> Value {
        self.envelope["circuit"] = self.circuit.to_json();
        self.envelope
    }
}

impl Serialize for LoweredProgram {
    fn serialize<S: Serializer>(&self, serializer: S) -> Result<S::Ok, S::Error> {
        let fields = self.envelope.as_object().expect("system checkpoint");
        let mut map = serializer.serialize_map(Some(fields.len()))?;
        for (name, value) in fields {
            if name == "circuit" {
                map.serialize_entry(name, &self.circuit)?;
            } else {
                map.serialize_entry(name, value)?;
            }
        }
        map.end()
    }
}

pub fn lower_to_circuit(
    program: &Program,
    input: Input<'_>,
    producer: &str,
    runtime: &str,
) -> Result<LoweredProgram, Error> {
    if producer.trim().is_empty() || runtime.trim().is_empty() {
        return Err(Error("S2 requires compiler and runtime identities".into()));
    }
    let validation = timing::span("lower.validate_program");
    match input {
        Input::Sql(_) => program.validate_compiler_output(),
        Input::Checkpoint => {
            program.validate(Default::default(), Default::default(), Default::default())
        }
    }
    .map_err(|e| Error(e.to_string()))?;
    drop(validation);
    let mut checkpoint: Value = serde_json::from_str(include_str!("system.s2.json"))
        .map_err(|e| Error(format!("invalid compiler system circuit: {e}")))?;
    system::check_catalog(program, &checkpoint["circuit"])?;
    let options =
        serde_json::to_value(&program.context.options).map_err(|e| Error(e.to_string()))?;
    if !(0..=2).contains(&program.context.options.language.optimization_level) {
        return Err(Error("expected SQL optimization level 0, 1 or 2".into()));
    }
    // Copy options the binder and lowerer handle, and those consumed after S2.
    // The remaining effective options must match the supported system profile.
    for key in [
        "incrementalize",
        "optimizationLevel",
        "lenient",
        "generateInputForEveryTable",
        "ignoreOrderBy",
        "streaming",
        "unrestrictedIOTypes",
        "throwOnError",
    ] {
        checkpoint["options"]["languageOptions"][key] = options["languageOptions"][key].clone();
    }
    for key in [
        "gen2",
        "runtimePath",
        "emitJsonErrors",
        "enterprise",
        "testing",
        "emitHandles",
        "trimInputs",
    ] {
        checkpoint["options"]["ioOptions"][key] = options["ioOptions"][key].clone();
    }
    let multi_crates = !program.context.options.io.crates.is_empty();
    checkpoint["options"]["ioOptions"]["multiCrates"] = multi_crates.into();
    for group in ["languageOptions", "ioOptions"] {
        for (key, expected) in checkpoint["options"][group]
            .as_object()
            .expect("system profile")
        {
            let actual = if key == "multiCrates" {
                Value::Bool(multi_crates)
            } else {
                options[group][key].clone()
            };
            if actual != *expected {
                return Err(Error(format!("unsupported S2 profile option {key}")));
            }
        }
    }
    let mut sources =
        serde_json::to_value(&program.context.sources).map_err(|e| Error(e.to_string()))?;
    if let Input::Sql(filename) = input {
        sources["file"] = filename.into();
    }
    if !program.context.unresolved_view_lateness.is_empty() {
        return Err(Error(
            "S2 lowering requires a program without pending lateness".into(),
        ));
    }
    checkpoint["sources"] = sources;
    let (plan, plan_ids) = plan::build(program)?;
    checkpoint["calcite_plan"] = plan;
    checkpoint["producer_commit"] = producer.into();
    checkpoint["runtime_abi"] = runtime.into();

    let (settings, warning_policy) = settings::lower(program)?;
    checkpoint["settings"] = settings;
    let has_query = program
        .statements
        .iter()
        .any(|s| s.source().visible && matches!(s, Statement::CreateView { .. }));
    if has_query || matches!(input, Input::Checkpoint) {
        view::restore_system_scan(&mut checkpoint, program)?;
    }
    let mut ids = source_table::Ids::after(&checkpoint["circuit"], program, plan_ids);
    let mut declared_views = std::collections::HashMap::new();
    let mut precision_warnings = std::collections::HashSet::new();
    let statements = timing::span("lower.statements");
    for (index, statement) in program.statements.iter().enumerate() {
        let diagnostics = &mut checkpoint["diagnostics"];
        apply_boundary(diagnostics, &program.diagnostics.before[index]);
        if !statement.source().visible || matches!(statement, Statement::SetOption { .. }) {
            continue;
        }
        if let Statement::CreateFunction { function, .. } = statement {
            functions::declare(
                &mut checkpoint,
                &mut precision_warnings,
                &mut ids,
                program,
                *function,
            )?;
            continue;
        }
        // Scalar and collection aliases have already been resolved at each
        // use site. Only struct declarations create a DBSP item.
        if let Statement::CreateType {
            ty,
            attributes,
            name,
            name_diagnostic,
            ..
        } = statement
        {
            if let Some(attributes) = attributes {
                let context = diagnostics["context"].clone();
                source_table::precision_warnings(
                    [*ty],
                    &program.table.type_table,
                    &source_table::location(&name_diagnostic.origin),
                    &context,
                    &mut precision_warnings,
                    diagnostics["messages"]
                        .as_array_mut()
                        .expect("system diagnostics"),
                );
                source_table::declare_record(
                    &mut checkpoint["circuit"],
                    &mut ids,
                    name,
                    name_diagnostic,
                    attributes,
                    &program.table.type_table,
                    *ty,
                )?;
            } else if matches!(
                program.table.type_table.types[ty.0 as usize].kind,
                feldera_sql_rel_model::types::TypeKind::Row { .. }
            ) {
                return Err(Error(
                    "a ROW type declaration requires named attributes".into(),
                ));
            }
            continue;
        }
        let context = diagnostics["context"].clone();
        if let Statement::ModifyTable {
            source,
            name,
            insert: true,
            relation: Some(relation),
            columns,
        } = statement
        {
            // Literal inserts have no circuit state. The runtime test corpus
            // carries their input rows in its captured commands.
            let warnings = feldera_sql_rel_model::literal_insert::validate(
                program,
                &program.statements[..index],
                name,
                columns.as_deref(),
                *relation,
            )
            .map_err(Error)?;
            if matches!(
                program.properties.relations[*relation as usize].fields,
                feldera_sql_rel_model::relation_properties::Properties::Project { .. }
            ) {
                // compileConstantProject allocates an input-row variable even
                // when every projected expression is independent of that row.
                let next = checkpoint["next_generated_name"]
                    .as_u64()
                    .ok_or_else(|| Error("missing generated name counter".into()))?;
                checkpoint["next_generated_name"] = (next + 1).into();
            }
            let messages = checkpoint["diagnostics"]["messages"]
                .as_array_mut()
                .expect("system diagnostics");
            if !program.context.options.io.testing {
                let ignored = feldera_sql_rel_model::literal_insert::ignored_warning(
                    source,
                    &program.diagnostics.before[index].context,
                );
                messages.push(wire_warning(&ignored));
            }
            // Java constructs the VALUES row type before visiting its literal
            // cells. Each cell can retain a narrower fractional precision.
            let row = program.producers.relations[*relation as usize].row;
            let cells = projection::expressions(program, *relation)?
                .iter()
                .map(|id| program.expressions.expressions[id.0 as usize].ty);
            source_table::precision_warnings(
                std::iter::once(row).chain(cells),
                &program.table.type_table,
                &source_table::range(0, 0, 0, 0),
                &context,
                &mut precision_warnings,
                messages,
            );
            for warning in warnings {
                messages.push(serde_json::json!({
                    "context":context, "range":source_table::range(0, 0, 0, 0), "warning":true,
                    "continuation":false, "type":warning.kind, "message":warning.message
                }));
            }
            continue;
        }
        if let Statement::CreateTable { source, schema, .. }
        | Statement::CreateView { source, schema, .. } = statement
        {
            let messages = checkpoint["diagnostics"]["messages"]
                .as_array_mut()
                .expect("system diagnostics");
            if let Statement::CreateView { root, .. } = statement {
                values::precision_warnings(
                    program,
                    root.relation,
                    &context,
                    &mut precision_warnings,
                    messages,
                )?;
            }
            // The reference converts the row type of a VALUES or projection
            // at the relational node, before visiting the view declaration.
            use feldera_sql_rel_model::relation_properties::Properties;
            let position = match statement {
                Statement::CreateView { root, .. }
                    if matches!(
                        program.properties.relations[root.relation as usize].fields,
                        Properties::Values { .. }
                            | Properties::Project { .. }
                            | Properties::Uncollect { .. }
                    ) =>
                {
                    source_table::range(0, 0, 0, 0)
                }
                _ => source_table::statement_position(source),
            };
            source_table::precision_warnings(
                program.catalog.schemas[*schema as usize]
                    .columns
                    .iter()
                    .map(|c| c.ty),
                &program.table.type_table,
                &position,
                &context,
                &mut precision_warnings,
                messages,
            );
            if matches!(statement, Statement::CreateTable { .. }) {
                let values = program.catalog.schemas[*schema as usize].values;
                let roots = &program.expressions.value_uses[values as usize].roots;
                source_table::precision_warnings(
                    roots
                        .iter()
                        .map(|root| program.expressions.expressions[root.0 as usize].ty),
                    &program.table.type_table,
                    &source_table::range(0, 0, 0, 0),
                    &context,
                    &mut precision_warnings,
                    messages,
                );
            }
        }
        if let Statement::CreateView {
            schema,
            emit_final: -1,
            root,
            ..
        } = statement
        {
            let messages = checkpoint["diagnostics"]["messages"]
                .as_array_mut()
                .expect("system diagnostics");
            projection::view_expression_warnings(
                program,
                root.relation,
                &context,
                &mut precision_warnings,
                messages,
            )?;
            view::lower(
                &mut checkpoint,
                program,
                &mut ids,
                statement,
                declared_views
                    .get(&program.catalog.schemas[*schema as usize].name.name)
                    .copied(),
            )
            .map_err(|error| {
                Error(format!(
                    "view {}: {error}",
                    program.catalog.schemas[*schema as usize].name.name
                ))
            })?;
            continue;
        }
        let (source, schema, identifier) = match statement {
            Statement::DeclareView {
                source,
                schema,
                name,
            } => {
                declared_views.insert(
                    name.name.clone(),
                    &program.catalog.schemas[*schema as usize],
                );
                (source, schema, None)
            }
            Statement::CreateTable {
                source,
                schema,
                name_diagnostic,
                foreign_keys,
                ..
            } if foreign_keys.is_empty() => (source, schema, Some(name_diagnostic)),
            _ => return Err(Error("unsupported statement in Rust S2 lowering".into())),
        };
        let schema = &program.catalog.schemas[*schema as usize];
        if schema.columns.iter().any(|c| c.unused) {
            return Err(Error(format!(
                "unsupported unused field on table {}",
                schema.name.name
            )));
        }
        let (operator, metadata) = source_table::lower(
            schema,
            program,
            source,
            identifier,
            &mut ids,
            &mut checkpoint["diagnostics"],
        )?;
        let graph = &mut checkpoint["circuit"];
        graph["allOperators"]
            .as_array_mut()
            .expect("system circuit")
            .push(operator);
        if identifier.is_some() {
            graph["metadata"]["inputs"]
                .as_array_mut()
                .expect("system schema")
                .push(metadata);
        }
    }
    drop(statements);
    let diagnostics = &mut checkpoint["diagnostics"];
    apply_boundary(diagnostics, &program.diagnostics.after);
    // CompilerMessages retains the first occurrence across binding and lowering.
    let mut reported = std::collections::HashSet::new();
    diagnostics["messages"]
        .as_array_mut()
        .expect("system diagnostics")
        .retain(|warning| {
            let class = warning["type"].as_str().expect("diagnostic type");
            !warning_policy.suppresses(class) && reported.insert(warning.clone())
        });
    if let Some(first) = diagnostics["messages"]
        .as_array()
        .and_then(|m| m.first())
        .filter(|_| warning_policy.promotes())
    {
        return Err(Error(format!("{}: {}", first["type"], first["message"])));
    }
    let graph = &mut checkpoint["circuit"];
    if program.context.options.language.streaming {
        // Streaming applies to every table, including the two compiler-owned sources.
        for operator in graph["allOperators"]
            .as_array_mut()
            .expect("circuit operators")
        {
            if operator["class"] == "DBSPSourceMultisetOperator" {
                operator["metadata"]["changes"] = "AppendOnly".into();
            }
        }
    }

    origin_order::assign(graph)?;
    let decode = timing::span("lower.decode");
    let circuit = ids
        .operators
        .into_circuit(graph.take())?
        .with_program_settings(&checkpoint["settings"])?;
    drop(decode);
    circuit.provenance().map_err(|e| Error(e.to_string()))?;
    Ok(LoweredProgram {
        circuit,
        envelope: checkpoint,
        warning_policy,
    })
}

fn apply_boundary(diagnostics: &mut Value, boundary: &DiagnosticBoundary) {
    let messages = diagnostics["messages"]
        .as_array_mut()
        .expect("system diagnostics");
    messages.extend(boundary.messages.iter().map(wire_warning));
    diagnostics["context"] = source_table::location(&boundary.context);
}

fn wire_warning(warning: &feldera_sql_rel_model::diagnostics::FrontendWarning) -> Value {
    serde_json::json!({
        "context":source_table::location(&warning.context),
        "range":source_table::location(&warning.range),
        "warning":true, "continuation":warning.continuation,
        "type":warning.category, "message":warning.message
    })
}
