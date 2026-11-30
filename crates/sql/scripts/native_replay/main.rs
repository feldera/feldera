//! Host for a generated Cranelift bundle and its pipeline's Rust UDF module.
mod record;
use native_pipeline::udf_bindings;

use anyhow::{bail, ensure, Context, Result};
use dbsp::circuit::{CircuitConfig, CircuitStorageConfig, Mode, StorageConfig};
use dbsp::typed_batch::IndexedZSetReader;
use feldera_sql_native::{engine, runtime::Program};
use feldera_sqllib::Timestamp;
use feldera_types::{
    program_schema::{ProgramSchema, Relation},
    serde_with_context::{DeserializeWithContext, SqlSerdeConfig},
};
use serde::Deserialize;
use serde_json::{json, Value as Json};
use std::{
    collections::{BTreeMap, BTreeSet},
    env,
    fs::File,
    io::{self, BufReader},
    path::PathBuf,
    sync::Arc,
};

#[derive(Deserialize)]
struct Step {
    table: String,
    changes: Vec<Change>,
    expected: BTreeMap<String, Vec<Json>>,
}

#[derive(Deserialize)]
#[serde(rename_all = "lowercase")]
enum Change {
    Insert(Json),
    Delete(Json),
}

fn relation<'a>(relations: &'a [Relation], name: &str) -> Result<&'a Relation> {
    relations
        .iter()
        .find(|r| r.name.name() == name)
        .with_context(|| format!("unknown relation {name}"))
}

type Updates = BTreeMap<String, Vec<Json>>;

fn collect(ports: &engine::Ports, schema: &ProgramSchema, updates: &mut Updates) -> Result<()> {
    for (name, rows) in updates {
        let fields = &relation(&schema.outputs, name)?.fields;
        let handle = ports
            .outputs
            .get(name)
            .with_context(|| format!("missing output {name}"))?;
        let batch = handle
            .take_from_worker(0)
            .context("missing output batch")?
            .consolidate();
        for (v, (), w) in batch.iter() {
            let row = record::write_row(fields, &v)?;
            let change = if w > 0 {
                json!({"insert":row})
            } else {
                json!({"delete":row})
            };
            rows.extend(std::iter::repeat_n(change, w.unsigned_abs().try_into()?));
        }
    }
    Ok(())
}

fn main() -> Result<()> {
    let args: Vec<_> = env::args_os().skip(1).collect();
    let [bundle, fixture, clock, extra @ ..] = args.as_slice() else {
        bail!("expected BUNDLE TRANSACTIONS.json CLOCK [CHECKPOINT_AFTER STORAGE_DIR]")
    };
    let bundle = PathBuf::from(bundle);
    let schema: ProgramSchema =
        serde_json::from_reader(BufReader::new(File::open(bundle.join("schema.json"))?))?;
    let steps: Vec<Step> = serde_json::from_reader(BufReader::new(File::open(fixture)?))?;
    ensure!(!steps.is_empty(), "empty native replay");
    let checkpoint = match extra {
        [] => None,
        [count, directory] => {
            let count: usize = count.to_str().context("invalid checkpoint step")?.parse()?;
            ensure!(
                (1..steps.len()).contains(&count),
                "checkpoint must fall between transactions"
            );
            Some((count, PathBuf::from(directory)))
        }
        _ => bail!("expected both CHECKPOINT_AFTER and STORAGE_DIR"),
    };
    let names: BTreeSet<_> = steps.iter().flat_map(|step| step.expected.keys()).collect();
    let empty: Updates = names
        .into_iter()
        .map(|name| (name.clone(), Vec::new()))
        .collect();
    let start = |initial| -> Result<_> {
        let mut config = CircuitConfig::with_workers(1);
        if let Some((_, path)) = &checkpoint {
            let storage = CircuitStorageConfig::for_config(
                StorageConfig {
                    path: path
                        .to_str()
                        .context("storage path must be UTF-8")?
                        .to_owned(),
                    cache: Default::default(),
                },
                Default::default(),
            )?
            .with_init_checkpoint(initial);
            config = config
                .with_mode(Mode::Persistent)
                .with_storage(Some(storage));
        }
        // SAFETY: this local benchmark opens the bundle produced by sql2dbsp for this host.
        let mut program = unsafe {
            Program::load(&bundle.join(format!("circuit.{}", env::consts::DLL_EXTENSION)))?
        };
        udf_bindings::bind(&mut program)?;
        engine::start(Arc::new(program), config)
    };
    let (mut circuit, mut ports) = start(None)?;
    let mut rows = empty.clone();
    if let Some(input) = ports.inputs.get("now") {
        use feldera_sql_native::{runtime::udf::UdfValue, Value};
        let ts = Json::String(clock.to_str().context("clock must be UTF-8")?.into());
        let t = <Timestamp as DeserializeWithContext<SqlSerdeConfig>>::deserialize_with_context(
            &ts,
            &SqlSerdeConfig::default(),
        )?;
        input.push(Value::Row(vec![t.encode()]), 1);
        circuit.transaction()?;
        collect(&ports, &schema, &mut rows)?;
    }
    let mut transcript = Vec::with_capacity(steps.len());
    for step in steps {
        let fields = &relation(&schema.inputs, &step.table)?.fields;
        let input = ports
            .inputs
            .get(&step.table)
            .context("missing input handle")?;
        for change in step.changes {
            let (row, weight) = match change {
                Change::Insert(row) => (row, 1),
                Change::Delete(row) => (row, -1),
            };
            input.push(record::read_row(fields, &row)?, weight);
        }
        circuit.transaction()?;
        collect(&ports, &schema, &mut rows)?;
        transcript.push(std::mem::replace(&mut rows, empty.clone()));
        if checkpoint
            .as_ref()
            .is_some_and(|(step, _)| *step == transcript.len())
        {
            let saved = circuit.checkpoint().run()?;
            circuit
                .kill()
                .map_err(|_| anyhow::anyhow!("native worker failed before restore"))?;
            drop(ports);
            (circuit, ports) = start(Some(saved.uuid))?;
        }
    }
    circuit
        .kill()
        .map_err(|_| anyhow::anyhow!("native worker failed on shutdown"))?;
    serde_json::to_writer(io::stdout().lock(), &transcript)?;
    Ok(())
}
