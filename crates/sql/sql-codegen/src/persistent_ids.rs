//! Persistent and local code IDs for the standalone compiler's physical streams.
mod aggregate;
mod component;
mod expression;
use crate::{
    table_ids::{digest, hash_json, table_id, table_metadata},
    types::rust_type,
};
use feldera_sql_ir::{
    Circuit, CircuitEditor, Error, Field, InnerKind, Node, NodeId, OperatorKind as Op, OutputPort,
};
use feldera_sql_opt::{display_type, editor_multiplicities, Multiplicities};
use serde_json::{json, Map, Value};
use std::collections::HashMap;

#[derive(Copy, Clone, Eq, PartialEq)]
pub enum HashProfile {
    Classic,
    Gen2,
}

#[derive(Default)]
struct Hashes {
    global: Option<String>,
    local: Option<String>,
}

fn json_digest(object: Map<String, Value>, suffix: &str) -> String {
    let mut text = String::new();
    hash_json(&Value::Object(object), 0, &mut text);
    text.push_str(suffix);
    digest(&text)
}

struct Encoder<'a> {
    edit: &'a CircuitEditor,
    profile: HashProfile,
    inner: HashMap<NodeId, Option<String>>,
}

pub(super) fn render_initializer(
    edit: &CircuitEditor,
    id: NodeId,
    out: &mut String,
) -> Result<bool, Error> {
    expression::render(edit, id, 0, out)
}

impl Encoder<'_> {
    fn inner_hash(&mut self, id: NodeId) -> Result<Option<String>, Error> {
        if let Some(hash) = self.inner.get(&id) {
            return Ok(hash.clone());
        }
        let hash = match self.edit.node(id)?.inner_kind() {
            Some(InnerKind::Type(_)) => rust_type(self.edit.circuit(), id).ok().map(|s| digest(&s)),
            Some(InnerKind::AggregateList) => aggregate::render(self.edit, id)?.map(|s| digest(&s)),
            Some(InnerKind::Expression(_)) => {
                let mut s = String::new();
                expression::render(self.edit, id, 0, &mut s)?.then(|| digest(&s))
            }
            _ => None,
        };
        self.inner.insert(id, hash.clone());
        Ok(hash)
    }

    fn metadata(&mut self, value: &Field) -> Result<Option<Value>, Error> {
        Ok(Some(match value {
            Field::Data(value) => value.clone(),
            Field::Reference(id) | Field::Definition(id) => {
                return Ok(self.inner_hash(*id)?.map(Value::String))
            }
            Field::Object(fields) => {
                let mut object = Map::new();
                for (key, value) in fields {
                    let Some(value) = self.metadata(value)? else {
                        return Ok(None);
                    };
                    object.insert(key.clone(), value);
                }
                Value::Object(object)
            }
            Field::Array(fields) => {
                let mut values = Vec::with_capacity(fields.len());
                for field in fields {
                    let Some(value) = self.metadata(field)? else {
                        return Ok(None);
                    };
                    values.push(value);
                }
                Value::Array(values)
            }
        }))
    }

    fn view_fields(&mut self, op: &Node) -> Result<Option<Map<String, Value>>, Error> {
        let Some(Field::Object(fields)) = op.field("metadata") else {
            return Err(Error::new("missing view metadata"));
        };
        let mut metadata = Map::new();
        for key in [
            "viewName",
            "viewKind",
            "emitFinalColumn",
            "columns",
            "recursive",
            "system",
            "properties",
        ] {
            let Some(field) = fields.get(key) else {
                continue;
            };
            if self.profile == HashProfile::Classic {
                if key == "properties" {
                    continue;
                }
                if key == "columns" {
                    metadata.insert(key.into(), json!([]));
                    continue;
                }
            }
            let Some(value) = self.metadata(field)? else {
                return Ok(None);
            };
            metadata.insert(key.into(), value);
        }
        let mut metadata = Value::Object(metadata);
        feldera_sql_ir::public_operator_metadata(&mut metadata)?;
        let name = op
            .field("viewName")
            .ok_or_else(|| Error::new("missing view name"))?;
        let Some(name) = self.metadata(name)? else {
            return Ok(None);
        };
        Ok(Some(
            [("viewName".into(), name), ("metadata".into(), metadata)]
                .into_iter()
                .collect(),
        ))
    }

    fn local_inputs(
        &mut self,
        ports: impl Iterator<Item = OutputPort>,
    ) -> Result<Option<Vec<Value>>, Error> {
        let mut inputs = Vec::new();
        for port in ports {
            let port = self.edit.circuit().resolve_output(port)?;
            let producer = self.edit.node(port.operator)?;
            // A multi-output producer selects its type by port number.
            if port.number != 0 || producer.field("outputType").is_none() {
                return Ok(None);
            }
            let Some(ty) = self.inner_hash(producer.edge("outputType")?)? else {
                return Ok(None);
            };
            inputs.push(Value::String(ty));
        }
        Ok(Some(inputs))
    }

    fn operator(
        &mut self,
        op: &Node,
        multiset: bool,
        previous: &HashMap<NodeId, Hashes>,
        site: &component::Site<'_>,
    ) -> Result<Hashes, Error> {
        let graph = self.edit.circuit();
        let kind = op.operator_kind().expect("circuit member");
        if matches!(kind, Op::SourceMultiset | Op::SourceMap | Op::SourceLazyMap) {
            let hash = table_id(graph, op)?;
            return Ok(Hashes {
                global: hash.clone().filter(|_| !site.withhold_global),
                local: hash,
            });
        }
        // Each list follows the operator's InnerVisitor.accept property order.
        let fields: &[&str] = match kind {
            Op::JoinFilterMap | Op::LeftJoinFilterMap | Op::StarJoinFilterMap => {
                &["outputType", "function", "filter", "map"]
            }
            Op::Aggregate | Op::StreamAggregate => &["aggregate", "outputType", "function"],
            Op::AggregateLinearPostprocess => &["outputType", "function", "postProcess"],
            Op::Waterline => &["outputType", "function", "init", "extractTs"],
            Op::ChainAggregate => &["outputType", "function", "init"],
            Op::RowNumber => &["outputType", "function", "outputProducer"],
            Op::IndexedTopK => &[
                "outputType",
                "function",
                "limit",
                "outputProducer",
                "equalityComparator",
            ],
            Op::ViewDeclaration => &["originalRowType", "outputType"],
            Op::Sink | Op::View => &["originalRowType", "outputType", "function"],
            Op::Map
            | Op::MapIndex
            | Op::Filter
            | Op::FlatMap
            | Op::FlatMapIndex
            | Op::Join
            | Op::JoinIndex
            | Op::LeftJoin
            | Op::LeftJoinIndex
            | Op::StarJoin
            | Op::StarJoinIndex
            | Op::IncrementalConstant
            | Op::Constant
            | Op::Sum
            | Op::AtomicSum
            | Op::Apply
            | Op::Window
            | Op::Subtract
            | Op::Negate
            | Op::Delta
            | Op::Integrate
            | Op::Differentiate
            | Op::Distinct
            | Op::StreamDistinct
            | Op::Deindex
            | Op::Noop
            | Op::Positive => &["outputType", "function"],
            _ => return Ok(Hashes::default()),
        };
        let mut common = Map::new();
        for &key in fields {
            if matches!(key, "function" | "aggregate" | "filter" | "map")
                && op.field(key).and_then(Field::node_id).is_none()
            {
                continue;
            }
            let Some(hash) = self.inner_hash(op.edge(key)?)? else {
                return Ok(Hashes::default());
            };
            common.insert(key.into(), hash.into());
        }
        common.insert("class".into(), op.class().into());
        common.insert("depth".into(), site.depth.into());
        let mut suffix = Map::new();
        suffix.insert("isMultiset".into(), multiset.into());
        if kind == Op::ViewDeclaration {
            let Some(metadata) = table_metadata(graph, op, multiset)? else {
                return Ok(Hashes::default());
            };
            let Some(name) = self.metadata(
                op.field("tableName")
                    .ok_or_else(|| Error::new("missing declaration name"))?,
            )?
            else {
                return Ok(Hashes::default());
            };
            suffix.insert("tableName".into(), name);
            suffix.insert("metadata".into(), metadata);
        }
        if matches!(kind, Op::Sink | Op::View) {
            let Some(view) = self.view_fields(op)? else {
                return Ok(Hashes::default());
            };
            suffix.extend(view);
        }
        if matches!(
            kind,
            Op::Join
                | Op::JoinIndex
                | Op::JoinFilterMap
                | Op::LeftJoin
                | Op::LeftJoinIndex
                | Op::LeftJoinFilterMap
        ) {
            suffix.insert(
                "balanced".into(),
                op.data("balanced")
                    .ok_or_else(|| Error::new("missing join balance flag"))?
                    .clone(),
            );
        }
        if kind == Op::IndexedTopK {
            suffix.insert(
                "numbering".into(),
                op.data("numbering")
                    .ok_or_else(|| Error::new("missing TopK numbering"))?
                    .clone(),
            );
        }
        if kind == Op::Window {
            for key in ["lowerInclusive", "upperInclusive", "lowerUnbounded"] {
                let flag = op
                    .data(key)
                    .and_then(Value::as_bool)
                    .ok_or_else(|| Error::new(format!("missing window flag {key}")))?;
                suffix.insert(key.into(), flag.into());
            }
        }
        let ports = || op.inputs().chain(site.feedback);
        let local = self.local_inputs(ports())?.map(|inputs| {
            let mut local = common.clone();
            local.insert("inputs".into(), inputs.into());
            local.extend(suffix.clone());
            json_digest(local, "")
        });
        let mut hashes = Hashes {
            global: None,
            local,
        };
        if site.withhold_global {
            return Ok(hashes);
        }
        let mut inputs = Vec::new();
        for port in ports() {
            let hash = match previous.get(&port.operator) {
                Some(Hashes {
                    global: Some(hash), ..
                }) => hash.as_str(),
                // The first traversal reaches the declaration before its feedback stream.
                None if site.feedback == Some(port) => "",
                _ => return Ok(hashes),
            };
            inputs.push(json!({"outputNumber": port.number, "operator":hash}));
        }
        if kind != Op::ViewDeclaration {
            let Some(ty) = display_type(graph, op.edge("outputType")?)? else {
                return Ok(hashes);
            };
            common.insert("outputTypes".into(), digest(&format!("{ty};")).into());
        }
        if let Some(prefix) = site.prefix {
            common.insert("prefix".into(), prefix.into());
        }
        common.insert("inputs".into(), inputs.into());
        common.extend(suffix);
        hashes.global = Some(json_digest(common, site.version));
        Ok(hashes)
    }
}

/// Global IDs depend on every input. A partial encoding can still supply a local code ID.
/// A retention policy whose prefix cannot be encoded withholds the global ID.
pub fn annotate_stream_ids(
    graph: Circuit,
    profile: HashProfile,
) -> Result<(Circuit, Multiplicities), Error> {
    let edit = CircuitEditor::new(graph);
    let facts = editor_multiplicities(&edit)?;
    let mut encoder = Encoder {
        edit: &edit,
        profile,
        inner: HashMap::new(),
    };
    let hashes = component::stream_hashes(&mut encoder, &facts)?;
    let mut owners = HashMap::new();
    for (&id, value) in &hashes {
        if let Some(hash) = &value.global {
            if let Some(previous) = owners.insert(hash, id) {
                return Err(Error::new(format!(
                    "operators {previous:?} and {id:?} have the same persistent ID {hash}"
                )));
            }
        }
    }
    let mut graph = edit.finish()?;
    for (id, hashes) in hashes {
        if hashes.global.is_none() && hashes.local.is_none() {
            let op = graph.node(id).expect("circuit member");
            if op.operator_hash(true)?.is_none() && op.operator_hash(false)?.is_none() {
                continue;
            }
        }
        let annotations = graph.annotations_mut(id)?;
        annotations.retain(|a| a["class"] != "OperatorHash");
        for (global, hash) in [(true, hashes.global), (false, hashes.local)] {
            if let Some(hash) = hash {
                annotations.push(json!({"class":"OperatorHash", "hash":hash, "global":global}));
            }
        }
    }
    Ok((graph, facts))
}
