//! Bind and lower pipeline SQL in a supervised process. Only its caller can
//! publish artifacts after the optimizer and emitter have also succeeded.
use super::{current_executable, AtPath, Failure, Request, Supervisor};
use crate::{diagnostics, write_json};
use feldera_sql_binder::{CompilationMode, SqlProfile, WorkspaceOutput};
use std::{
    fs::{self, File},
    io::{self, BufWriter, Write},
    path::Path,
    process::{Command, ExitCode},
};

pub(super) fn compile(
    request: &Request,
    supervisor: &Supervisor,
    scratch: &Path,
) -> Result<(), Failure> {
    let manifest = scratch.join("frontend.json");
    write_json(File::create_new(&manifest)?, request)?;
    let output = scratch.join("frontend");
    let log = scratch.join("bind.log");
    let mut command = Command::new(current_executable()?);
    command.arg("--frontend-worker").arg(&manifest).arg(&output);
    let status = supervisor.run(&mut command, &log, true)?;
    if status.success() {
        return Ok(());
    }
    let error = output.join("failure.json");
    if error.is_file() {
        return Err(serde_json::from_reader(File::open(&error)?)
            .at("decode the front-end failure", &error)?);
    }
    Err(Failure::Internal(format!(
        "Rust front end exited with {status}: {}",
        fs::read_to_string(log)?.trim()
    )))
}

fn checkpoint(request: &Request) -> Result<feldera_sql_lower::LoweredProgram, Failure> {
    let sql = fs::read_to_string(&request.sql).at("read SQL", &request.sql)?;
    let workspace = match &request.workspace {
        Some(ws) => Some(WorkspaceOutput {
            crate_name: &ws.crate_name,
            runtime_path: ws
                .runtime_sources
                .to_str()
                .ok_or_else(|| Failure::Internal("The runtime source path must be UTF-8".into()))?,
        }),
        None => None,
    };
    let mode = CompilationMode {
        engine: request.engine,
        profile: SqlProfile::Pipeline,
        optimization_level: 2,
        lenient: false,
        workspace,
    };
    let filename = request.sql.to_string_lossy();
    let mut program = match mode.bind_sql(filename.to_string(), &sql) {
        Ok(program) => program,
        Err(failure) => {
            let messages = diagnostics::binding_messages(&sql, &failure)
                .map_err(|error| Failure::Internal(error.to_string()))?;
            if messages.is_empty() {
                return Err(Failure::Internal(format!(
                    "Rust front end cannot bind this program: {failure}"
                )));
            }
            return Err(Failure::Sql(messages.into()));
        }
    };
    // This option selects the classic printer's crate dependencies.
    program.context.options.io.enterprise = request.enterprise;
    feldera_sql_lower::lower_to_circuit(
        &program,
        feldera_sql_lower::Input::Sql(Some(&filename)),
        &request.producer_commit,
        &request.runtime_abi,
    )
    .map_err(|error| Failure::Internal(error.to_string()))
}

pub(crate) fn run(manifest: &Path, output: &Path) -> io::Result<ExitCode> {
    let request = Request::read(manifest)?;
    fs::create_dir(output)?;
    match checkpoint(&request) {
        Ok(checkpoint) => {
            let mut file = BufWriter::new(File::create_new(output.join("s2.json"))?);
            write_json(&mut file, &checkpoint)?;
            file.flush()?;
            Ok(ExitCode::SUCCESS)
        }
        Err(error) => {
            write_json(File::create_new(output.join("failure.json"))?, &error)?;
            Ok(ExitCode::FAILURE)
        }
    }
}
