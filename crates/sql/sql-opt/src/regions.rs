//! Validate circuit regions before the circuit is handed to DBSP.
//! Match the two traversals of TagRegions. Conflicts remove a region everywhere.

use feldera_sql_ir::{BodyOrder, Circuit, Field, NodeId};
use serde_json::Value;
use std::{
    collections::{BTreeMap, BTreeSet},
    error::Error,
};

#[derive(Clone, Debug, Eq, Ord, PartialEq, PartialOrd, serde::Serialize)]
pub struct Region {
    tag: String,
    id: i64,
}

fn region(annotation: &Value) -> Result<Option<Region>, Box<dyn Error>> {
    let tag = match annotation["class"].as_str() {
        Some("RegionAnnotation") => annotation["tag"].as_str().ok_or("region requires a tag")?,
        Some("GlobalAggregate") => "agg_zero",
        _ => return Ok(None),
    };
    let id = annotation["id"]
        .as_i64()
        .ok_or("region requires an integer id")?;
    Ok(Some(Region {
        tag: tag.to_owned(),
        id,
    }))
}

fn regions(circuit: &Circuit, id: NodeId) -> Result<Vec<Region>, Box<dyn Error>> {
    let Some(Field::Data(Value::Array(annotations))) =
        circuit.node(id).and_then(|n| n.field("annotations"))
    else {
        return Err(format!("operator {id:?} requires annotations").into());
    };
    annotations
        .iter()
        .filter_map(|a| region(a).transpose())
        .collect()
}

/// Detect conflicts in circuit postorder using the original input annotations.
pub fn conflicting_regions(circuit: &Circuit) -> Result<BTreeSet<Region>, Box<dyn Error>> {
    let order = circuit.operator_order(BodyOrder::Postorder)?;
    let mut removed = BTreeSet::new();
    let mut predecessors = BTreeMap::<NodeId, BTreeSet<Region>>::new();
    for &id in &order {
        let mut local = regions(circuit, id)?;
        local.retain(|r| !removed.contains(r));
        // Java orders the tag's variable names lexically, including the numeric suffix.
        local.sort_by_cached_key(|region| format!("{}_{}", region.tag, region.id));
        removed.extend(local.iter().skip(1).cloned());
        let mut ancestors = BTreeSet::new();
        for port in circuit.node(id).expect("ordered operator").inputs() {
            let direct = regions(circuit, port.operator)?;
            if let Some(current) = local.first() {
                if direct.contains(current) {
                    continue;
                }
                if predecessors
                    .get(&port.operator)
                    .ok_or("unvisited region predecessor")?
                    .contains(current)
                {
                    removed.insert(current.clone());
                }
            }
            ancestors.extend(direct);
        }
        ancestors.extend(local);
        predecessors.insert(id, ancestors);
    }
    Ok(removed)
}

pub fn tag_regions(mut circuit: Circuit) -> Result<Circuit, Box<dyn Error>> {
    let removed = conflicting_regions(&circuit)?;
    for id in circuit.operator_order(BodyOrder::Postorder)? {
        circuit.annotations_mut(id)?.retain(|a| {
            !region(a)
                .expect("annotations validated before mutation")
                .is_some_and(|r| removed.contains(&r))
        });
    }
    Ok(circuit)
}

#[cfg(test)]
mod tests {
    use super::*;
    use serde_json::json;

    #[test]
    fn gap_and_overlapping_regions_remove_conflicts_across_the_graph() {
        let region = |id| json!({"class":"RegionAnnotation","tag":"agg_zero","id":id});
        let ops = [
            vec![
                region(3),
                region(2),
                region(10),
                json!({"class":"RegionAnnotation","tag":"join","id":10}),
            ],
            vec![],
            vec![json!({"class":"GlobalAggregate","id":10})],
            vec![region(2)],
        ];
        let ops = ops.into_iter().enumerate().map(|(i, annotations)| {
            let inputs = i.checked_sub(1).map(|p| json!({"outputNumber":0,"operator":{"node":p}}));
            json!({"class":"DBSPMapOperator","id":i,"annotations":annotations,"inputs":inputs.into_iter().collect::<Vec<_>>()})
        }).collect::<Vec<_>>();
        let circuit = Circuit::from_json(
            json!({"class":"DBSPCircuit","id":9,"declarations":[],"allOperators":ops}),
        )
        .unwrap();
        let out = tag_regions(circuit).unwrap().to_json();
        assert!(out["allOperators"]
            .as_array()
            .unwrap()
            .iter()
            .all(|op| op["annotations"] == json!([])));
    }
}
