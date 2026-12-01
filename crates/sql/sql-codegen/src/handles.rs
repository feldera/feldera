//! Emit the classic DBSP circuit factory with typed input and output handles.
mod chunks;
pub(super) mod workspace;
use crate::{
    expression::{Locations, Printer},
    node,
    types::rust_type,
};
use feldera_sql_ir::{Circuit, Error, NodeId, OperatorKind as Op, OutputPort};
use std::fmt::Write;

const IMPORTS: &str = r#"use dbsp::{
    DBSPHandle, Error, OutputHandle, Runtime, TypedBox, ZSetHandle,
    algebra::{Semigroup, DefaultSemigroup, UnimplementedSemigroup, MulByRef, AddByRef, HasZero},
    circuit::{Circuit as _, CircuitConfig, RootCircuit, StepSize, Stream},
    dynamic::DynData,
    operator::{ConstantGenerator, IncrementalConstantGenerator, MinSemigroup, MaxSemigroup},
    typed_batch::SpineSnapshot, utils::*, zset,
};
use feldera_sqllib::*;
use std::cell::LazyCell;
"#;

fn stream(c: &Circuit, port: OutputPort) -> Result<String, Error> {
    let NodeId::Outer(id) = port.operator else {
        return Err(Error::new("expected operator input"));
    };
    if c.node(port.operator).and_then(|n| n.operator_kind()) == Some(Op::Nested) {
        return Ok(format!("s{id}_{}", port.number));
    }
    if port.number != 0 {
        return Err(Error::new("expected a single-output stream"));
    }
    Ok(format!("s{id}"))
}

fn tuple(items: &[String]) -> String {
    if items.is_empty() {
        "()".into()
    } else {
        format!("({},)", items.join(", "))
    }
}

pub fn rust_handles(circuit: &Circuit, incremental: bool) -> Result<String, Error> {
    emit_handles(
        circuit,
        None,
        incremental,
        feldera_sql_opt::stream_multiplicities(circuit)?,
    )
}

pub(super) fn emit_handles(
    circuit: &Circuit,
    declarations: Option<&str>,
    incremental: bool,
    facts: feldera_sql_opt::Multiplicities,
) -> Result<String, Error> {
    let mut out = String::from("#![allow(non_snake_case, non_camel_case_types, unused_imports, unused_variables, unused_parens, unused_mut)]\n");
    let shared = crate::declarations::shared_types(circuit)?;
    // Wide tuple derives can exceed rustc's default macro expansion depth.
    let width = shared.tuples.keys().next_back().copied().unwrap_or(0);
    if width > 120 {
        writeln!(out, "#![recursion_limit = \"{}\"]", width * 2).unwrap();
    }
    out.push_str(IMPORTS);
    for definition in shared.tuples.values() {
        out.push_str(definition);
    }
    out.push_str(&shared.source);
    let mut writer = CircuitWriter {
        circuit,
        locations: None,
        facts,
        body: String::new(),
        inputs: Vec::new(),
        outputs: Vec::new(),
    };
    if let Some(declarations) = declarations {
        out.push_str(declarations);
        if circuit
            .root()
            .edges("declarations")?
            .iter()
            .filter_map(|&d| {
                let function = circuit.node(d)?.edge("item").ok()?;
                let function = circuit.node(function)?.edge("function").ok()?;
                Some(circuit.node(function)?.field("body").is_none())
            })
            .any(|external| external)
        {
            out.push_str("pub mod udf;\npub use udf::*;\n");
        }
    } else if !circuit.root().edges("declarations")?.is_empty() {
        return Err(Error::new(
            "circuit declarations require a shared Rust module",
        ));
    }
    let helpers = if circuit
        .operators()
        .nth(chunks::OPERATORS_PER_FUNCTION)
        .is_some()
    {
        Some(chunks::emit(&mut writer)?)
    } else {
        for (id, _) in circuit.operators() {
            writer.operator(id, "RootCircuit")?;
        }
        None
    };
    writer.inputs.extend(writer.outputs);
    let (types, handles): (Vec<_>, Vec<_>) = writer.inputs.into_iter().unzip();
    // Put one handle per line in large signatures and return expressions.
    let handle_tuple = |items: &[String]| {
        if helpers.is_some() && !items.is_empty() {
            format!("(\n{},\n)", items.join(",\n"))
        } else {
            tuple(items)
        }
    };
    writeln!(
        out,
        "pub fn circuit(cconf: CircuitConfig) -> Result<(DBSPHandle, {}), Error> {{",
        handle_tuple(&types)
    )
    .unwrap();
    if !incremental {
        out.push_str("    let cconf = cconf.with_step_size(StepSize::FullSteps);\n");
    }
    writeln!(
        out,
        "    Runtime::init_circuit(cconf, |circuit| {{\n{}        Ok({})\n    }})\n}}",
        writer.body,
        handle_tuple(&handles)
    )
    .unwrap();
    if let Some(helpers) = helpers {
        out.push_str(&helpers);
    }
    Ok(out)
}

struct CircuitWriter<'a> {
    circuit: &'a Circuit,
    locations: Option<Locations>,
    facts: feldera_sql_opt::Multiplicities,
    body: String,
    inputs: Vec<(String, String)>,
    outputs: Vec<(String, String)>,
}

impl CircuitWriter<'_> {
    fn operator(&mut self, id: NodeId, scope: &str) -> Result<(), Error> {
        let circuit = self.circuit;
        let op = node(circuit, id)?;
        let NodeId::Outer(number) = id else {
            return Err(Error::new("expected operator identity"));
        };
        let kind = op.operator_kind().expect("body operator");
        if kind == Op::Nested {
            return self.nested(id);
        }
        if kind == Op::ViewDeclaration {
            return Ok(());
        }
        let ports = op
            .inputs()
            .map(|p| stream(circuit, p))
            .collect::<Result<Vec<_>, _>>()?;
        let hash = op.operator_hash(true)?.map(|id| format!("Some({id:?})"));
        self.simple(id, number, scope, &ports, hash.as_deref())
    }

    fn simple(
        &mut self,
        id: NodeId,
        number: u64,
        scope: &str,
        ports: &[String],
        persistent_id: Option<&str>,
    ) -> Result<(), Error> {
        let circuit = self.circuit;
        let op = node(circuit, id)?;
        let kind = op.operator_kind().expect("body operator");
        let printer = Printer {
            circuit,
            locations: self.locations.as_ref(),
        };
        let facts = &self.facts;
        let hash = persistent_id.unwrap_or("None");
        let unary = || match ports {
            [input] => Ok(input.as_str()),
            _ => Err(Error::new(format!("{} requires one input", op.class()))),
        };
        let function = || printer.expression(op.edge("function")?);
        let output_id = op.edge("outputType")?;
        let output = rust_type(circuit, output_id)?;
        let distinct = if facts.get(&OutputPort {
            operator: id,
            number: 0,
        }) == Some(&false)
        {
            ".mark_distinct()"
        } else {
            ""
        };
        match kind {
            Op::SourceMultiset => {
                let row = rust_type(circuit, node(circuit, output_id)?.edge("elementType")?)?;
                writeln!(
                    self.body,
                    "        let (s{number}, h{number}) = circuit.add_input_zset::<{row}>();"
                )
                .unwrap();
                self.inputs
                    .push((format!("ZSetHandle<{row}>"), format!("h{number}")));
            }
            Op::Sink => {
                let input = unary()?;
                writeln!(
                    self.body,
                    "        let h{number} = {input}.accumulate_output_persistent({hash});"
                )
                .unwrap();
                self.outputs.push((
                    format!("OutputHandle<SpineSnapshot<{output}>>"),
                    format!("h{number}"),
                ));
                return Ok(());
            }
            _ => {
                let rhs = match kind {
                    Op::Delta => format!("{}.delta0(circuit)", unary()?),
                    Op::View | Op::Noop => format!("{}.clone()", unary()?),
                    Op::AtomicSum => {
                        let streams = ports
                            .iter()
                            .map(|p| format!("({p}.clone(), true)"))
                            .collect::<Vec<_>>();
                        format!(
                            "circuit.accumulate_concat_zsets(&[{}]).shard()",
                            streams.join(", ")
                        )
                    }
                    Op::Sum => {
                        let (first, rest) = ports
                            .split_first()
                            .ok_or_else(|| Error::new("sum requires an input"))?;
                        let terms: Vec<_> = rest.iter().map(|term| format!("&{term}")).collect();
                        format!("{first}.sum([{}])", terms.join(", "))
                    }
                    Op::Negate => format!("{}.neg()", unary()?),
                    Op::StreamJoin
                    | Op::LeftJoin
                    | Op::Join
                    | Op::StreamJoinIndex
                    | Op::LeftJoinIndex
                    | Op::JoinIndex => {
                        let [left, right] = ports else {
                            return Err(Error::new("join requires two inputs"));
                        };
                        let method = match kind {
                            Op::StreamJoin => "stream_join",
                            Op::LeftJoin => "left_join",
                            Op::StreamJoinIndex => "stream_join_index",
                            Op::LeftJoinIndex => "left_join_index",
                            Op::JoinIndex => "join_index",
                            _ => "join",
                        };
                        let suffix = if kind.supports_balanced_join()
                            && op.data("balanced").and_then(|v| v.as_bool()) == Some(true)
                        {
                            "_balanced"
                        } else {
                            ""
                        };
                        let indexed = matches!(
                            kind,
                            Op::StreamJoinIndex | Op::LeftJoinIndex | Op::JoinIndex
                        );
                        let closure =
                            printer.closure(node(circuit, op.edge("function")?)?, indexed)?;
                        format!("{left}.{method}{suffix}(&{right}, {closure})")
                    }
                    Op::ChainAggregate => format!(
                        "{}.chain_aggregate_persistent({hash}, {}, {})",
                        unary()?,
                        printer.expression(op.edge("init")?)?,
                        function()?
                    ),
                    Op::AggregateLinearPostprocess => format!(
                        "{}.aggregate_linear_postprocess_persistent({hash}, {}, {})",
                        unary()?,
                        function()?,
                        printer.expression(op.edge("postProcess")?)?
                    ),
                    Op::StarJoin | Op::StarJoinIndex => {
                        let count = ports.len();
                        let nested = if scope == "RootCircuit" {
                            ""
                        } else {
                            "_nested"
                        };
                        let inputs = ports
                            .iter()
                            .map(|s| format!("&{s}"))
                            .collect::<Vec<_>>()
                            .join(", ");
                        let indexed = kind == Op::StarJoinIndex;
                        let suffix = if indexed { "_index" } else { "" };
                        let closure =
                            printer.closure(node(circuit, op.edge("function")?)?, indexed)?;
                        format!("inner_star_join{suffix}{count}{nested}({inputs}, {closure})")
                    }
                    Op::RowNumber | Op::IndexedTopK => {
                        let cmp =
                            crate::declarations::comparator_name(circuit, op.edge("function")?)?;
                        let produce = printer.expression(op.edge("outputProducer")?)?;
                        if kind == Op::IndexedTopK {
                            if crate::text(op, "numbering")? != "ROW_NUMBER" {
                                return Err(Error::new("unsupported TopK numbering"));
                            }
                            let limit = printer.expression(op.edge("limit")?)?;
                            format!("{}.topk_row_number_custom_order_persistent::<{cmp}, _, _>({hash}, {limit}, {produce})", unary()?)
                        } else {
                            format!("{}.row_number_custom_order_persistent::<{cmp}, _, _>({hash}, {produce})",unary()?)
                        }
                    }
                    Op::Deindex => format!("{}.map({})", unary()?, function()?),
                    Op::StreamAggregate | Op::Aggregate => {
                        if kind == Op::Aggregate {
                            format!("{}.aggregate_persistent({hash}, {})", unary()?, function()?)
                        } else {
                            format!("{}.stream_aggregate({})", unary()?, function()?)
                        }
                    }
                    Op::Map | Op::MapIndex | Op::Filter | Op::FlatMap | Op::FlatMapIndex => {
                        let method = match kind {
                            Op::Map => "map",
                            Op::MapIndex => "map_index",
                            Op::Filter => "filter",
                            Op::FlatMap => "flat_map",
                            _ => "flat_map_index",
                        };
                        format!("{}.{method}({})", unary()?, function()?)
                    }
                    Op::Constant | Op::IncrementalConstant => {
                        let generator = if kind == Op::Constant {
                            "ConstantGenerator"
                        } else {
                            "IncrementalConstantGenerator"
                        };
                        format!("circuit.add_source({generator}::new({}))", function()?)
                    }
                    Op::Differentiate | Op::Integrate | Op::StreamDistinct | Op::Distinct => {
                        let method = match kind {
                            Op::Differentiate => "differentiate",
                            Op::Integrate => "integrate",
                            Op::StreamDistinct => "stream_distinct",
                            _ => "distinct",
                        };
                        format!("{}.{method}()", unary()?)
                    }
                    _ => {
                        return Err(Error::new(format!(
                            "unsupported classic Rust operator {}",
                            op.class()
                        )))
                    }
                };
                writeln!(
                    self.body,
                    "        let s{number}: Stream<{scope}, {output}> = {rhs}{distinct};"
                )
                .unwrap();
            }
        }
        if persistent_id.is_some() {
            writeln!(self.body, "        s{number}.set_persistent_id({hash});").unwrap();
        }

        Ok(())
    }

    fn nested(&mut self, id: NodeId) -> Result<(), Error> {
        let c = self.circuit;
        let op = node(c, id)?;
        let children = op.edges("allOperators")?;
        let mut declarations = std::collections::BTreeMap::new();
        for &child in &children {
            let n = node(c, child)?;
            if n.operator_kind() == Some(Op::ViewDeclaration) {
                let name = n.relation_name("tableName")?;
                declarations.insert(name.strip_suffix("-decl").unwrap_or(name), child);
            }
        }
        let (Some(feldera_sql_ir::Field::Array(ports)), Some(feldera_sql_ir::Field::Array(names))) =
            (op.field("internalOutputs"), op.field("outputViews"))
        else {
            return Err(Error::new("missing recursive outputs"));
        };
        if names.len() != ports.len() {
            return Err(Error::new(
                "recursive outputs have different names and ports",
            ));
        }
        let mut published = Vec::new();
        let mut feedback = Vec::new();
        let mut types = Vec::new();
        let mut results = Vec::new();
        let mut feedback_ids = String::new();
        let mut export_ids = String::new();
        for (index, (port, name)) in ports.iter().zip(names).enumerate() {
            let Some(source) = OutputPort::from_field(port) else {
                if !matches!(port,feldera_sql_ir::Field::Data(v) if v.is_null()) {
                    return Err(Error::new("invalid recursive output"));
                }
                published.push("_".to_owned());
                feedback.push("_".to_owned());
                types.push("()".into());
                results.push("()".into());
                continue;
            };
            let name = name.identifier()?;
            let ty = node(c, source.operator)?.edge("outputType")?;
            let NodeId::Outer(number) = id else {
                return Err(Error::new("missing recursive operator id"));
            };
            published.push(format!("s{number}_{index}"));
            results.push(stream(c, source)?);
            types.push(format!(
                "Stream<dbsp::circuit::NestedCircuit, {}>",
                rust_type(c, ty)?
            ));
            let export = node(c, source.operator)?.operator_hash(true)?;
            if let Some(hash) = export {
                let stream = &published[index];
                writeln!(
                    export_ids,
                    "        {stream}.set_persistent_id(Some(\"{hash}.export\"));"
                )
                .unwrap();
            }
            if let Some(&decl @ NodeId::Outer(number)) = declarations.get(name) {
                let stream = format!("s{number}");
                if let Some(hash) = node(c, decl)?.operator_hash(true)? {
                    writeln!(
                        feedback_ids,
                        "            {stream}.set_persistent_id(Some({hash:?}));"
                    )
                    .unwrap();
                }
                feedback.push(stream);
            } else if let Some(hash) = export {
                let stream = format!("delay{index}");
                writeln!(
                    feedback_ids,
                    "            {stream}.set_persistent_id(Some(\"{hash}.delay\"));"
                )
                .unwrap();
                feedback.push(stream);
            } else {
                feedback.push("_".to_owned());
            }
        }
        writeln!(
            self.body,
            "        let {} = circuit.recursive(|circuit, {}: {}| {{",
            tuple(&published),
            tuple(&feedback),
            tuple(&types)
        )
        .unwrap();
        // Stateful readers capture their input's ID at construction.
        self.body.push_str(&feedback_ids);
        for child in children {
            self.operator(child, "dbsp::circuit::NestedCircuit")?;
        }
        writeln!(
            self.body,
            "            Ok({})\n        }})?;",
            tuple(&results)
        )
        .unwrap();
        self.body.push_str(&export_ids);
        Ok(())
    }
}
