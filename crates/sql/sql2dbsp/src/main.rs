//! Local compiler entry points for SQL source and versioned circuit checkpoints.

mod checkpoint;
mod dataflow;
mod gen2_output;
mod native_output;
use sql2dbsp::diagnostics;
#[cfg(unix)]
mod hybrid;
mod worker;

use feldera_sql_binder::{CompilationMode, Engine, SqlProfile, WorkspaceOutput};
use feldera_sql_ir::timing;
use std::{
    env,
    ffi::{OsStr, OsString},
    fs,
    io::{self, Write},
    path::Path,
    process::ExitCode,
};

const USAGE: &str =
    "Usage: sql2dbsp (--check-syntax | --syntax-diagnostics | --format | --emit-plan) FILE
       sql2dbsp [--engine classic|gen2] [-O 0|1|2] [--lenient] [-i | --pipeline-profile] [--workspace CRATE RUNTIME_PATH] (--emit-s1 | --bind-submissions | --preview | --schema) FILE
       sql2dbsp [--engine classic|gen2] [-O 0|1|2] [--lenient] [-i | --pipeline-profile] [--workspace CRATE RUNTIME_PATH] --emit-s2 PRODUCER RUNTIME_ABI FILE
       sql2dbsp --emit-native LIBRARY FILE
       sql2dbsp --emit-native-bundle NEW_DIR FILE
       sql2dbsp [-i] --emit-rust-handles FILE
       sql2dbsp --emit-rust-workspace CRATE RUNTIME_PATH NEW_DIR FILE
       sql2dbsp --emit-gen2 NEW_DIR FILE
       sql2dbsp (--emit-udf-stubs | --emit-sql-functions) FILE
       sql2dbsp --lower-submissions PRODUCER RUNTIME_ABI REQUEST.json
       sql2dbsp --lower-s1 PRODUCER RUNTIME_ABI FILE
       sql2dbsp --hybrid REQUEST.json NEW_ATTEMPT_DIR
       sql2dbsp --s3-to-rust-handles FILE
       sql2dbsp --s3-worker PRODUCER RUNTIME_ABI CHECKPOINT NEW_ATTEMPT_DIR
       sql2dbsp (--incrementalize | --propagate-empty-sources | --remove-constant-filters | --merge-sums | --remove-i-after-d | --remove-deindex | --remove-noops | --optimize-noops | --fuse-array-agg | --cse) NEXT_GENERATED_NAME CIRCUIT.json
       sql2dbsp --insert-limiters STATE.json CIRCUIT.json
       sql2dbsp (--statistics | --check-no-integral | --check-recursion | --check-hints | --declare-comparators | --gen2-passes | --compact-names | --tag-regions | --cse) CIRCUIT.json
       sql2dbsp (--s3-to-gen2 | --s3-to-dataflow | --s3-to-diagnostics | --s3-to-artifacts) FILE
Use - to read from standard input.";

#[derive(serde::Deserialize)]
#[serde(deny_unknown_fields)]
struct SubmissionRequest {
    id: String,
    submissions: Vec<feldera_sql_binder::Submission>,
}

enum OptimizerPass {
    Cse,
    Incrementalize,
    PropagateEmptySources,
    RemoveConstantFilters,
    MergeSums,
    RemoveIAfterD,
    RemoveDeindex,
    RemoveNoops,
    OptimizeNoops,
    FuseIntoArrayAgg,
}

enum LowerInput<'a> {
    Sql(CompilationMode<'a>),
    S1,
    Submissions,
}

enum Command<'a> {
    Syntax,
    SyntaxDiagnostics,
    Statistics,
    CheckHints,
    CheckNoIntegral,
    CheckRecursion,
    Comparators,
    Gen2Passes,
    CompactNames,
    TagRegions,
    Cse,
    Optimizer(OptimizerPass, u64),
    Limiters(&'a OsStr),
    Format,
    Preview(CompilationMode<'a>),
    Schema(CompilationMode<'a>),
    Bind(CompilationMode<'a>),
    Submissions(CompilationMode<'a>),
    Plan,
    CompileRust(bool),
    CompileWorkspace(WorkspaceOutput<'a>, &'a OsStr),
    CompileGen2(&'a OsStr),
    CompileNative(&'a OsStr),
    CompileNativeBundle(&'a OsStr),
    UdfStubs,
    SqlFunctions,
    RustHandles,
    Lower {
        input: LowerInput<'a>,
        producer: &'a str,
        runtime: &'a str,
    },
    Checkpoint(checkpoint::Output),
}

impl<'a> Command<'a> {
    fn parse(args: &'a [OsString]) -> Option<(Self, &'a OsStr)> {
        if let [flag, mode, file] = args {
            if flag == "-i" && mode == "--emit-rust-handles" {
                return Some((Self::CompileRust(true), file));
            }
        }
        let mut remaining = args;
        let mut engine = None;
        let mut optimization_level = None;
        let mut lenient = false;
        let mut profile = None;
        let mut workspace = None;
        loop {
            match remaining {
                [flag, value, rest @ ..] if flag == "--engine" && engine.is_none() => {
                    engine = Some(match value.to_str()? {
                        "classic" => Engine::Classic,
                        "gen2" => Engine::Gen2,
                        _ => return None,
                    });
                    remaining = rest;
                }
                [flag, rest @ ..] if flag == "--lenient" && !lenient => {
                    lenient = true;
                    remaining = rest;
                }
                [flag, rest @ ..] if flag == "-i" && profile.is_none() => {
                    profile = Some(SqlProfile::Incremental);
                    remaining = rest;
                }
                [flag, value, rest @ ..] if flag == "-O" && optimization_level.is_none() => {
                    let level = value.to_str()?.parse().ok()?;
                    if !(0..=2).contains(&level) {
                        return None;
                    }
                    optimization_level = Some(level);
                    remaining = rest;
                }
                [flag, rest @ ..] if flag == "--pipeline-profile" && profile.is_none() => {
                    profile = Some(SqlProfile::Pipeline);
                    remaining = rest;
                }
                [flag, name, path, rest @ ..] if flag == "--workspace" && workspace.is_none() => {
                    workspace = Some(WorkspaceOutput {
                        crate_name: name.to_str()?,
                        runtime_path: path.to_str()?,
                    });
                    remaining = rest;
                }
                _ => break,
            }
        }
        if remaining.len() != args.len()
            && !matches!(
                remaining.first()?.to_str()?,
                "--emit-s1" | "--emit-s2" | "--bind-submissions" | "--preview" | "--schema"
            )
        {
            return None;
        }
        if workspace.is_some() && engine != Some(Engine::Classic) {
            return None;
        }
        let compilation = CompilationMode {
            engine: engine.unwrap_or(Engine::Gen2),
            profile: profile.unwrap_or(SqlProfile::Batch),
            optimization_level: optimization_level.unwrap_or(2),
            lenient,
            workspace,
        };
        match remaining {
            [mode, directory, file] if mode == "--emit-gen2" => {
                Some((Self::CompileGen2(directory), file))
            }
            [mode, name, runtime, directory, file] if mode == "--emit-rust-workspace" => Some((
                Self::CompileWorkspace(
                    WorkspaceOutput {
                        crate_name: name.to_str()?,
                        runtime_path: runtime.to_str()?,
                    },
                    directory,
                ),
                file,
            )),
            [mode, library, file] if mode == "--emit-native" => {
                Some((Self::CompileNative(library), file))
            }
            [mode, directory, file] if mode == "--emit-native-bundle" => {
                Some((Self::CompileNativeBundle(directory), file))
            }
            [mode, state, file] if mode == "--insert-limiters" => {
                Some((Self::Limiters(state), file))
            }
            [mode, next, file] => {
                let pass = match mode.to_str()? {
                    "--cse" => OptimizerPass::Cse,
                    "--incrementalize" => OptimizerPass::Incrementalize,
                    "--propagate-empty-sources" => OptimizerPass::PropagateEmptySources,
                    "--remove-constant-filters" => OptimizerPass::RemoveConstantFilters,
                    "--merge-sums" => OptimizerPass::MergeSums,
                    "--remove-i-after-d" => OptimizerPass::RemoveIAfterD,
                    "--remove-deindex" => OptimizerPass::RemoveDeindex,
                    "--remove-noops" => OptimizerPass::RemoveNoops,
                    "--optimize-noops" => OptimizerPass::OptimizeNoops,
                    "--fuse-array-agg" => OptimizerPass::FuseIntoArrayAgg,
                    _ => return None,
                };
                Some((Self::Optimizer(pass, next.to_str()?.parse().ok()?), file))
            }
            [mode, producer, runtime, file] => {
                let input = match mode.to_str()? {
                    "--emit-s2" => LowerInput::Sql(compilation),
                    "--lower-s1" => LowerInput::S1,
                    "--lower-submissions" => LowerInput::Submissions,
                    _ => return None,
                };
                Some((
                    Self::Lower {
                        input,
                        producer: producer.to_str()?,
                        runtime: runtime.to_str()?,
                    },
                    file,
                ))
            }
            [mode, file] => {
                let command = match mode.to_str()? {
                    "--cse" => Self::Cse,
                    "--tag-regions" => Self::TagRegions,
                    "--statistics" => Self::Statistics,
                    "--check-no-integral" => Self::CheckNoIntegral,
                    "--check-recursion" => Self::CheckRecursion,
                    "--check-hints" => Self::CheckHints,
                    "--declare-comparators" => Self::Comparators,
                    "--gen2-passes" => Self::Gen2Passes,
                    "--compact-names" => Self::CompactNames,
                    "--syntax-diagnostics" => Self::SyntaxDiagnostics,
                    "--preview" => Self::Preview(compilation),
                    "--check-syntax" => Self::Syntax,
                    "--format" => Self::Format,
                    "--schema" => Self::Schema(compilation),
                    "--bind-submissions" => Self::Submissions(compilation),
                    "--emit-s1" => Self::Bind(compilation),
                    "--emit-plan" => Self::Plan,
                    "--emit-rust-handles" => Self::CompileRust(false),
                    "--emit-udf-stubs" => Self::UdfStubs,
                    "--emit-sql-functions" => Self::SqlFunctions,
                    "--s3-to-rust-handles" => Self::RustHandles,
                    _ => Self::Checkpoint(checkpoint::Output::from_flag(mode)?),
                };
                Some((command, file))
            }
            _ => None,
        }
    }

    fn run(
        self,
        filename: Option<&Path>,
        source: &str,
    ) -> Result<ExitCode, Box<dyn std::error::Error>> {
        let mut output = io::BufWriter::new(io::stdout().lock());
        let name = || filename.map_or_else(|| "<stdin>".into(), |f| f.display().to_string());
        let mut status = ExitCode::SUCCESS;
        match self {
            Self::Preview(mode) => write_json(&mut output, &diagnostics::preview(mode, source)?)?,
            Self::SyntaxDiagnostics => {
                let diagnostic = diagnostics::syntax(source)?;
                if diagnostic.is_some() {
                    status = ExitCode::FAILURE;
                }
                let messages: Vec<_> = diagnostic.into_iter().collect();
                write_json(&mut output, &serde_json::Value::from(messages))?;
            }
            Self::Limiters(state) => {
                let graph = feldera_sql_ir::Circuit::from_json(feldera_sql_ir::parse_json(
                    source.as_bytes(),
                )?)?;
                let inputs = serde_json::from_slice(&fs::read(state)?)?;
                let mut warnings = Vec::new();
                let (result, next) = feldera_sql_opt::limiters::insert_limiters_with_warnings(
                    graph,
                    inputs,
                    &mut warnings,
                )?;
                let mut record = serde_json::json!({
                    "circuit": result.to_json(),
                    "next_generated_name": next
                });
                if !warnings.is_empty() {
                    record["warnings"] = warnings
                        .into_iter()
                        .map(|warning| {
                            serde_json::json!({
                                "range": warning.position,
                                "error_type": warning.kind,
                                "message": warning.message
                            })
                        })
                        .collect();
                }
                write_json(&mut output, &record)?;
            }
            Self::Statistics
            | Self::CheckNoIntegral
            | Self::CheckRecursion
            | Self::CheckHints
            | Self::Comparators
            | Self::Gen2Passes
            | Self::CompactNames
            | Self::TagRegions
            | Self::Cse
            | Self::Optimizer(_, _) => {
                let raw = feldera_sql_ir::parse_json(source.as_bytes())?;
                let circuit = feldera_sql_ir::Circuit::from_json(raw)?;
                let transformed = match self {
                    Self::Optimizer(pass, mut next) => {
                        let result = match pass {
                            OptimizerPass::Cse => {
                                feldera_sql_opt::common_subexpressions_with_names(
                                    circuit, &mut next,
                                )?
                            }
                            OptimizerPass::Incrementalize => {
                                feldera_sql_opt::incrementalize(circuit, &mut next)?
                            }
                            OptimizerPass::PropagateEmptySources => {
                                feldera_sql_opt::propagate_empty_sources(circuit, &mut next)?
                            }
                            OptimizerPass::RemoveConstantFilters => {
                                feldera_sql_opt::remove_constant_filters(circuit, &mut next)?
                            }
                            OptimizerPass::MergeSums => {
                                feldera_sql_opt::merge_sums(circuit, &mut next)?
                            }
                            OptimizerPass::RemoveIAfterD => {
                                feldera_sql_opt::remove_redundant_integrates(circuit, &mut next)?
                            }
                            OptimizerPass::RemoveDeindex => {
                                feldera_sql_opt::remove_deindex_operators(circuit, &mut next)?
                            }
                            OptimizerPass::RemoveNoops => {
                                feldera_sql_opt::remove_noops(circuit, &mut next)?
                            }
                            OptimizerPass::OptimizeNoops => {
                                feldera_sql_opt::optimize_noops(circuit, &mut next)?
                            }
                            OptimizerPass::FuseIntoArrayAgg => {
                                feldera_sql_opt::fuse_into_array_agg(circuit, &mut next)?
                            }
                        };
                        serde_json::json!({"circuit": result.to_json(), "next_generated_name": next})
                    }
                    Self::Cse => feldera_sql_opt::common_subexpressions(circuit)?.to_json(),
                    Self::Statistics => {
                        serde_json::to_value(feldera_sql_opt::circuit_statistics(&circuit)?)?
                    }
                    Self::CheckNoIntegral => match feldera_sql_opt::first_integral(&circuit)? {
                        Some(feldera_sql_ir::NodeId::Outer(id)) => id.into(),
                        Some(_) => unreachable!("integrator is an outer node"),
                        None => serde_json::Value::Null,
                    },
                    Self::CheckRecursion => {
                        serde_json::to_value(feldera_sql_opt::recursive_violation(&circuit)?)?
                    }
                    Self::CheckHints => {
                        serde_json::to_value(feldera_sql_opt::check_hints(&circuit)?)?
                    }
                    Self::Comparators => feldera_sql_opt::declare_comparators(circuit)?.to_json(),
                    Self::Gen2Passes => feldera_sql_opt::gen2_passes(circuit)?.to_json(),
                    Self::TagRegions => feldera_sql_opt::tag_regions(circuit)?.to_json(),
                    _ => feldera_sql_opt::compact_names(circuit)?.to_json(),
                };
                write_json(&mut output, &transformed)?;
            }
            Self::Syntax => {
                feldera_sql_parser::parse(source)?;
            }
            Self::Format => {
                let statements = feldera_sql_parser::parse(source)?;
                for statement in feldera_sql_parser::emit_statements(&statements)? {
                    writeln!(output, "{statement};")?;
                }
            }
            Self::Schema(mode) => write_json(&mut output, &mode.preview_schema(source)?)?,
            Self::RustHandles => {
                let mut input = feldera_sql_ir::parse_circuit_envelope(source.as_bytes())?;
                if input["stage"] != "S3-subset"
                    || input["schema_version"] != 4
                    || input["options"]["ioOptions"]["gen2"] != false
                {
                    return Err("expected a version 4 classic S3 checkpoint".into());
                }
                let incremental = input["options"]["languageOptions"]["incrementalize"]
                    .as_bool()
                    .ok_or("missing S3 incrementalize option")?;
                let graph = feldera_sql_ir::Circuit::from_checkpoint_json(input["circuit"].take())?
                    .with_program_settings(&input["settings"])?;
                output.write_all(
                    feldera_sql_codegen::rust_handles(&graph, incremental)?.as_bytes(),
                )?;
            }
            Self::CompileNative(_)
            | Self::CompileNativeBundle(_)
            | Self::CompileRust(_)
            | Self::CompileWorkspace(..)
            | Self::CompileGen2(_)
            | Self::UdfStubs
            | Self::SqlFunctions => {
                let mut mode = Engine::Classic.batch();
                if matches!(self, Self::CompileGen2(_)) {
                    mode = Engine::Gen2.batch();
                    mode.profile = SqlProfile::Pipeline;
                }
                if matches!(self, Self::CompileRust(true)) {
                    mode.profile = SqlProfile::Incremental;
                }
                if matches!(self, Self::CompileNativeBundle(_)) {
                    mode.profile = SqlProfile::Pipeline;
                }
                if let Self::CompileWorkspace(workspace, _) = self {
                    mode.profile = SqlProfile::Pipeline;
                    mode.workspace = Some(workspace);
                }
                let bind = timing::span("parse_and_bind");
                let program = mode.bind_sql(name(), source)?;
                drop(bind);

                let lower = timing::span("lower");
                let lowered = feldera_sql_lower::lower_to_circuit(
                    &program,
                    feldera_sql_lower::Input::Sql(None),
                    "local",
                    "local",
                )?;
                drop(program);
                let errors = diagnostics::initializer_errors(&lowered.circuit, source)?;
                drop(lower);
                if !errors.is_empty() {
                    write_json(io::stderr().lock(), &errors)?;
                    return Ok(ExitCode::FAILURE);
                }
                if let Self::CompileGen2(directory) = self {
                    gen2_output::compile(lowered, Path::new(directory))?;
                    return Ok(ExitCode::SUCCESS);
                }
                if let Self::CompileWorkspace(_, directory) | Self::CompileNativeBundle(directory) =
                    self
                {
                    let (circuit, mut metadata, policy) = lowered.into_emission_parts();
                    let next = metadata["next_generated_name"]
                        .as_u64()
                        .ok_or("missing generated name counter")?;
                    let messages = metadata["diagnostics"]["messages"].take();
                    let report = dataflow::Dataflow::from_checkpoint(metadata)?;
                    let write_report = |dir: &Path, circuit: &feldera_sql_ir::Circuit, warnings| {
                        diagnostics::write_optimized(
                            dir,
                            messages,
                            &report.lines,
                            warnings,
                            &policy,
                        )?;
                        report.write(dir, circuit)
                    };
                    if let Self::CompileWorkspace(workspace, _) = self {
                        feldera_sql_codegen::compile_workspace_with_report(
                            circuit,
                            next,
                            Path::new(directory),
                            Path::new(workspace.runtime_path),
                            workspace.crate_name,
                            |dir, circuit, warnings| {
                                write_report(
                                    dir,
                                    &feldera_sql_opt::compact_names(circuit)?,
                                    warnings,
                                )
                            },
                        )?;
                    } else {
                        native_output::bundle(circuit, next, Path::new(directory), write_report)?;
                    }
                    return Ok(ExitCode::SUCCESS);
                }
                let (circuit, next) = lowered.into_circuit();
                if let Self::CompileNative(library) = self {
                    let mut next = next;
                    let optimize = timing::span("optimize");
                    let (circuit, _) =
                        feldera_sql_codegen::prepare_handles_circuit(circuit, &mut next)?;
                    drop(optimize);
                    circuit.validate()?;

                    let _output = timing::span("output");
                    feldera_sql_native::compile(circuit, next, Path::new(library))
                        .map_err(|e| format!("{e:#}"))?;
                    return Ok(ExitCode::SUCCESS);
                }
                let rendered = if let Self::CompileRust(incremental) = self {
                    feldera_sql_codegen::compile_rust_handles_with_profile(
                        circuit,
                        next,
                        incremental,
                    )?
                } else if matches!(self, Self::SqlFunctions) {
                    feldera_sql_codegen::sql_functions(circuit, next)?
                } else {
                    feldera_sql_codegen::udf_stubs(&circuit)?
                };
                output.write_all(rendered.as_bytes())?;
            }
            Self::Plan => {
                let program = feldera_sql_binder::bind_sql(name(), source)?;
                write_json(&mut output, &feldera_sql_lower::query_plan(&program)?)?;
            }
            Self::Bind(mode) => write_json(&mut output, &mode.bind_sql(name(), source)?)?,
            Self::Submissions(mode) => {
                let request: SubmissionRequest = serde_json::from_str(source)?;
                write_json(
                    &mut output,
                    &mode.bind_submissions(request.id, &request.submissions)?,
                )?;
            }
            Self::Lower {
                input,
                producer,
                runtime,
            } => {
                let filename = filename.map(|f| f.to_string_lossy());
                let (program, input) = match input {
                    LowerInput::Sql(mode) => (
                        mode.bind_sql(name(), source)?,
                        feldera_sql_lower::Input::Sql(filename.as_deref()),
                    ),
                    LowerInput::S1 => {
                        let wire = feldera_sql_ir::parse_json(source.as_bytes())?;
                        (
                            serde_json::from_value(wire)?,
                            feldera_sql_lower::Input::Checkpoint,
                        )
                    }
                    LowerInput::Submissions => {
                        let request: feldera_sql_binder::RuntimeSubmissions =
                            serde_json::from_str(source)?;
                        (request.bind()?, feldera_sql_lower::Input::Checkpoint)
                    }
                };
                let circuit =
                    feldera_sql_lower::lower_to_circuit(&program, input, producer, runtime)?;
                drop(program);
                write_json(&mut output, &circuit)?;
            }
            Self::Checkpoint(kind) => kind.write(source, &mut output)?,
        }
        output.flush()?;
        Ok(status)
    }
}

fn write_json(mut output: impl Write, value: &impl serde::Serialize) -> io::Result<()> {
    serde_json::to_writer(&mut output, value)?;
    writeln!(output)
}

fn main() -> ExitCode {
    let timings = env::var_os("SQL2DBSP_TIMINGS").map(|path| {
        timing::enable();
        (path, std::time::Instant::now())
    });
    let status = run();
    if let Some((path, start)) = timings {
        let path = Path::new(&path);
        if let Err(error) = timing::write(path, start.elapsed()) {
            eprintln!("could not write timings to {}: {error}", path.display());
            return ExitCode::FAILURE;
        }
    }
    status
}

fn run() -> ExitCode {
    let args: Vec<_> = env::args_os().skip(1).collect();
    if matches!(args.as_slice(), [help] if help == "--help" || help == "-h") {
        println!("{USAGE}");
        return ExitCode::SUCCESS;
    }
    #[cfg(unix)]
    if let [mode, manifest, attempt] = args.as_slice() {
        if mode == "--frontend-worker" {
            return hybrid::run_frontend(Path::new(manifest), Path::new(attempt)).unwrap_or_else(
                |error| {
                    eprintln!("could not complete the Rust front end: {error}");
                    ExitCode::from(2)
                },
            );
        }
        if mode == "--hybrid" {
            return hybrid::run(Path::new(manifest), Path::new(attempt)).unwrap_or_else(|error| {
                eprintln!("could not complete hybrid compilation: {error}");
                ExitCode::from(2)
            });
        }
    }
    if let [mode, producer, runtime, checkpoint, attempt] = args.as_slice() {
        if mode == "--s3-worker" {
            let (Some(producer), Some(runtime)) = (producer.to_str(), runtime.to_str()) else {
                eprintln!("compiler identities must be UTF-8");
                return ExitCode::from(2);
            };
            return worker::run(Path::new(checkpoint), Path::new(attempt), producer, runtime)
                .unwrap_or_else(|error| {
                    eprintln!("could not publish worker result: {error}");
                    ExitCode::from(2)
                });
        }
    }
    let Some((command, file)) = Command::parse(&args) else {
        eprintln!("{USAGE}");
        return ExitCode::from(2);
    };
    let filename = (file != "-").then(|| Path::new(file));
    let label = filename.unwrap_or_else(|| Path::new("<stdin>")).display();
    let input = match filename {
        Some(file) => fs::read_to_string(file),
        None => io::read_to_string(io::stdin().lock()),
    };
    let source = match input {
        Ok(source) => source,
        Err(error) => {
            eprintln!("{label}: {error}");
            return ExitCode::from(2);
        }
    };
    match command.run(filename, &source) {
        Ok(status) => status,
        Err(error) => {
            eprintln!("{label}: {error}");
            ExitCode::FAILURE
        }
    }
}
