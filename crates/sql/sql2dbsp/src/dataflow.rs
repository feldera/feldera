use feldera_sql_ir::Circuit;
use serde_json::Value;
use std::{
    error::Error,
    fs::File,
    io::{BufWriter, Write},
    path::Path,
};

/// The SQL plan and original source lines are shared by both profiler formats.
/// Keep just these parts of the checkpoint during physical optimization.
pub(super) struct Dataflow {
    plan: Value,
    pub(super) lines: Value,
}

impl Dataflow {
    pub fn from_checkpoint(mut metadata: Value) -> Result<Self, Box<dyn Error>> {
        let plan = metadata["calcite_plan"].take();
        let lines = metadata["sources"]["lines"].take();
        if !plan.is_object()
            || !lines
                .as_array()
                .is_some_and(|lines| lines.iter().all(Value::is_string))
        {
            return Err("dataflow requires a relational plan and source lines".into());
        }
        Ok(Self { plan, lines })
    }

    pub fn write(self, directory: &Path, circuit: &Circuit) -> Result<(), Box<dyn Error>> {
        let mut writer = BufWriter::new(File::create_new(directory.join("dataflow.json"))?);
        writer.write_all(b"{\"calcite_plan\":")?;
        serde_json::to_writer(&mut writer, &self.plan)?;
        drop(self.plan);
        writer.write_all(b",\"sources\":")?;
        serde_json::to_writer(&mut writer, &self.lines)?;
        drop(self.lines);
        writer.write_all(b",\"mir\":")?;
        circuit.write_mir_json(&mut writer)?;
        writer.write_all(b"}\n")?;
        Ok(writer.flush()?)
    }
}
