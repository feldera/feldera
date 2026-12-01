//! Select regions that are incompatible with circuit topology.

use super::{array, field, uint};
use crate::{Error, Result};
use serde::Serialize;
use serde_json::{json, Value};
use std::collections::{BTreeSet, HashMap};

#[derive(Clone, Eq, Ord, PartialEq, PartialOrd, Serialize)]
struct Region {
    tag: String,
    id: i64,
}

#[derive(Default)]
struct RegionState {
    operators: HashMap<u64, OperatorRegions>,
    removed: BTreeSet<Region>,
}

struct OperatorRegions {
    attached: Vec<Region>,
    predecessors: BTreeSet<Region>,
}

pub(crate) fn conflicting_regions(circuit: &Value) -> Result<Value> {
    feldera_sql_difftest::compare_circuits(circuit, circuit)
        .map_err(|error| Error(error.to_string()))?;
    let mut state = RegionState::default();
    state.visit(array(circuit, "allOperators")?)?;
    Ok(json!(state.removed))
}

impl RegionState {
    fn visit(&mut self, operators: &[Value]) -> Result<()> {
        for operator in operators {
            if operator["class"] == "DBSPNestedOperator" {
                self.visit(array(operator, "allOperators")?)?;
            }
            self.visit_operator(operator)?;
        }
        Ok(())
    }

    fn visit_operator(&mut self, operator: &Value) -> Result<()> {
        let attached = array(operator, "annotations")?
            .iter()
            .filter_map(|annotation| region(annotation).transpose())
            .collect::<Result<Vec<_>>>()?;
        let mut remaining: Vec<_> = attached
            .iter()
            .filter(|region| !self.removed.contains(*region))
            .cloned()
            .collect();
        // Java orders by the variable name, including the decimal suffix.
        remaining.sort_by_cached_key(|region| format!("{}_{}", region.tag, region.id));
        self.removed.extend(remaining.iter().skip(1).cloned());

        let mut predecessors = BTreeSet::new();
        for input in array(operator, "inputs")? {
            let id = uint(field(input, "operator")?, "node")?;
            let source = self
                .operators
                .get(&id)
                .ok_or_else(|| Error(format!("missing region predecessor {id}")))?;
            if let Some(region) = remaining.first() {
                if source.attached.contains(region) {
                    continue;
                }
                if source.predecessors.contains(region) {
                    self.removed.insert(region.clone());
                }
            }
            predecessors.extend(source.attached.iter().cloned());
        }
        predecessors.extend(remaining);
        self.operators.insert(
            uint(operator, "id")?,
            OperatorRegions {
                attached,
                predecessors,
            },
        );
        Ok(())
    }
}

fn region(annotation: &Value) -> Result<Option<Region>> {
    let tag = match annotation["class"].as_str() {
        Some("GlobalAggregate") => "agg_zero",
        Some("RegionAnnotation") => annotation["tag"]
            .as_str()
            .ok_or_else(|| Error("missing region tag".into()))?,
        _ => return Ok(None),
    };
    let id = annotation["id"]
        .as_i64()
        .ok_or_else(|| Error("missing region id".into()))?;
    Ok(Some(Region {
        tag: tag.to_owned(),
        id,
    }))
}
