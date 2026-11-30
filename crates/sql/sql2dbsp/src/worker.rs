//! Emit the SQL compiler tail of a completed compiler attempt. The supervisor reads
//! only the published result directory. A killed worker leaves no ready result.
use crate::{
    checkpoint::{check_version, Output},
    diagnostics, gen2_output, write_json,
};
use serde_json::{json, Value};
use std::{
    error::Error,
    fs::{self, File},
    io::{self, BufWriter, Write},
    path::Path,
    process::ExitCode,
};

#[derive(Debug, serde::Deserialize, serde::Serialize)]
#[serde(rename_all = "snake_case")]
pub(super) enum Failure {
    Internal(String),
    Limit(String),
    Cancelled,
    Sql(Value),
}

impl Failure {
    /// A failed access to `path`. `operation` completes the sentence "Cannot ...".
    pub(super) fn at_path(operation: &str, path: &Path, error: impl std::fmt::Display) -> Self {
        Self::Internal(format!("Cannot {operation} {}: {error}", path.display()))
    }

    pub(super) fn check_messages(messages: &Value) -> Result<(), Self> {
        let entries = messages.as_array().ok_or_else(|| {
            Self::Internal(
                "Expected an array of compiler diagnostics. Check the compiler log".into(),
            )
        })?;
        let mut sql_error = false;
        for diagnostic in entries.iter().filter(|m| m["warning"] == false) {
            let kind = diagnostic["error_type"].as_str().unwrap_or_default();
            let message = diagnostic["message"].as_str().unwrap_or_default();
            match kind {
                "Optimizer resource limit" | "S3 export failed" | "S3 replay failed" => {
                    return Err(Self::Limit(format!("{kind}: {message}")));
                }
                "Error reading file"
                | "S2 replay failed"
                | "Compiler error"
                | "This is a bug in the compiler (please report it to the developers)" => {
                    return Err(Self::Internal(format!("{kind}: {message}")));
                }
                _ => sql_error = true,
            }
        }
        if sql_error {
            Err(Self::Sql(messages.clone()))
        } else {
            Ok(())
        }
    }

    pub(super) fn fields(self) -> (&'static str, Value, Value) {
        match self {
            Self::Internal(reason) => ("internal_error", reason.into(), json!([])),
            Self::Limit(reason) => ("resource_limit", reason.into(), json!([])),
            Self::Cancelled => ("cancelled", "compilation cancelled".into(), json!([])),
            Self::Sql(messages) => ("sql_error", Value::Null, messages),
        }
    }
}

fn write_file(dir: &Path, name: &str, document: &Value) -> io::Result<()> {
    let mut writer = BufWriter::new(File::create_new(dir.join(name))?);
    write_json(&mut writer, document)?;
    writer.flush()
}

fn emit(
    input: &Path,
    directory: &Path,
    producer: &str,
    runtime: &str,
) -> Result<Value, Box<dyn Error>> {
    let input = fs::read(input)?;
    let mut checkpoint = feldera_sql_ir::parse_circuit_envelope(&input)?;
    drop(input);
    check_version(&checkpoint)?;
    if producer.is_empty()
        || runtime.is_empty()
        || checkpoint["producer_commit"] != producer
        || checkpoint["runtime_abi"] != runtime
    {
        return Err("S3 producer or runtime ABI differs from the requested identity".into());
    }
    let messages = diagnostics::render(
        &checkpoint["diagnostics"]["messages"],
        &checkpoint["sources"]["lines"],
    )?;
    if Failure::check_messages(&messages).is_ok() {
        if checkpoint["options"]["ioOptions"]["gen2"] == true {
            let graph =
                feldera_sql_ir::Circuit::from_checkpoint_json(checkpoint["circuit"].take())?;
            write_file(directory, "diagnostics.json", &messages)?;
            gen2_output::write(directory, &graph, checkpoint)?;
        } else {
            let artifacts = Output::Artifacts.emit_checkpoint(checkpoint)?;
            for (field, filename) in [
                ("checkpoint", "s3.json"),
                ("schema", "schema.json"),
                ("dataflow", "dataflow.json"),
                ("diagnostics", "diagnostics.json"),
            ] {
                write_file(directory, filename, &artifacts[field])?;
            }
        }
    }
    Ok(messages)
}

/// The caller assigns a fresh attempt directory to each invocation. Owning it
/// exclusively prevents concurrent retries from mixing files. A single rename
/// publishes the status, messages, compiler identity and successful artifacts.
pub(super) fn run(
    input: &Path,
    attempt: &Path,
    producer: &str,
    runtime: &str,
) -> io::Result<ExitCode> {
    fs::create_dir(attempt)?;
    let mut staging = tempfile::tempdir_in(attempt)?;
    let mut result = json!({"schema_version":1,"compiler":"sql2dbsp","worker_version":env!("CARGO_PKG_VERSION"),
        "producer_commit":producer,"runtime_abi":runtime,"messages":[]});
    let outcome = emit(input, staging.path(), producer, runtime)
        .map_err(|error| Failure::Internal(error.to_string()))
        .and_then(|messages| {
            Failure::check_messages(&messages)?;
            Ok(messages)
        });
    let status = match outcome {
        Ok(messages) => {
            result["messages"] = messages;
            result["status"] = "ok".into();
            ExitCode::SUCCESS
        }
        Err(failure) => {
            // A late write or graph error may leave a partial artifact in staging.
            staging = tempfile::tempdir_in(attempt)?;
            let (status, reason, messages) = failure.fields();
            result["status"] = status.into();
            result["messages"] = messages;
            if !reason.is_null() {
                result["reason"] = reason;
            }
            ExitCode::FAILURE
        }
    };
    write_file(staging.path(), "result.json", &result)?;
    fs::rename(staging.path(), attempt.join("result"))?;
    Ok(status)
}
