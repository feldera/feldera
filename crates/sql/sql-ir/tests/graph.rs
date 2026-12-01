use feldera_sql_ir::{Circuit, Field, NodeId};
use serde_json::{json, Value};

fn recursive() -> Value {
    json!({
        "class": "DBSPCircuit", "id": 0, "declarations": [],
        "metadata": {"class": "catalog", "id": -1, "values": [{"node": 999}]},
        "allOperators": [
            {"node": 5},
            {"class": "DBSPNestedOperator", "id": 9, "inputs": [], "internalOutputs": [
                null, {"outputNumber": 0, "operator": {"node": 5}}
            ], "allOperators": []},
            {"class": "DBSPMapOperator", "id": 2, "inputs": [
                {"outputNumber": 1, "operator": {"node": 9}},
                {"outputNumber": 0, "operator": {
                    "class": "DBSPMapOperator", "id": 5, "inputs": [
                        {"outputNumber": 0, "operator":{"node": 2}}
                    ], "outputType": {"class":"DBSPTypeInteger", "id": 5}
                }}
            ], "outputType": {"node": 5}, "annotations": [{"class":"external", "id":5}],
            "provenance": {"children": [{"node": 999}]}}
        ]
    })
}

#[test]
fn preserves_shared_fields_ordered_ports_and_definition_sites() {
    let raw = recursive();
    let bytes = serde_json::to_vec(&raw).unwrap();
    let circuit = Circuit::from_json_bytes(&bytes).unwrap();
    assert_eq!(
        circuit.to_json(),
        Circuit::from_json(raw.clone()).unwrap().to_json()
    );
    let operators: Vec<_> = circuit.operators().map(|(id, _)| id).collect();
    assert_eq!(
        operators,
        [NodeId::Outer(5), NodeId::Outer(9), NodeId::Outer(2)]
    );
    let node = circuit.node(NodeId::Outer(2)).unwrap();
    assert!(matches!(
        node.field("outputType"),
        Some(Field::Reference(NodeId::Inner(5)))
    ));
    assert_eq!(
        circuit.node(NodeId::Inner(5)).unwrap().class(),
        "DBSPTypeInteger"
    );
    assert_eq!(circuit.to_json(), raw);
    assert!(circuit.matches_json(&raw));
    for (path, replacement) in [
        ("/allOperators/0", json!({"class":"DBSPMapOperator","id":5})),
        ("/allOperators/2/inputs/0/outputNumber", json!(0)),
        ("/metadata/values/0", json!({"node":0})),
        (
            "/allOperators/2/outputType",
            json!({"node":5, "unexpected":null}),
        ),
    ] {
        let mut changed = raw.clone();
        *changed.pointer_mut(path).unwrap() = replacement;
        assert!(!circuit.matches_json(&changed), "{path}");
    }
}

#[test]
fn cloned_graph_publishes_only_observable_edits() {
    let raw = recursive();
    let original = Circuit::from_json(raw.clone()).unwrap();
    let mut edited = original.clone();
    assert_eq!(edited.changed_graph(&original), None);
    assert_eq!(
        Circuit::from_json(raw.clone())
            .unwrap()
            .changed_graph(&original),
        None
    );

    edited.annotations_mut(NodeId::Outer(2)).unwrap().clear();
    let mut expected = raw.clone();
    expected["allOperators"][2]["annotations"] = json!([]);
    assert_eq!(edited.changed_graph(&original), Some(expected));
    assert_eq!(original.to_json(), raw);
}

#[test]
fn live_graph_retains_shared_inner_nodes_and_keeps_new_definitions() {
    let raw = recursive();
    let original = Circuit::from_json(raw.clone()).unwrap();
    let mut changed = raw.clone();
    let root = &mut changed["allOperators"][2];
    root["function"] = json!({"class":"DBSPVariablePath","id":6,"type":{"node":5},"variable":"v"});
    let graph = Circuit::from_json(changed).unwrap();
    let reply = graph.changed_live_graph(&original).unwrap();
    assert_eq!(reply["retained_inner"], json!([5]));
    let op = &reply["graph"]["allOperators"][2];
    assert_eq!(op["function"]["id"], 6);
    assert_eq!(op["inputs"][1]["operator"]["outputType"], json!({"node":5}));
    assert_eq!(op["function"]["type"], json!({"node":5}));
    assert_eq!(reply["graph"]["metadata"], raw["metadata"]);
}

#[test]
fn live_graph_replays_shared_inner_fields_that_refer_to_an_operator() {
    let mut raw = recursive();
    raw["allOperators"][2]["inputs"][1]["operator"]["outputType"]["ports"] =
        json!([{"outputNumber": 0, "operator": {"node": 5}}]);
    let original = Circuit::from_json(raw).unwrap();
    let mut changed = original.clone();
    changed.annotations_mut(NodeId::Outer(2)).unwrap().clear();
    assert!(changed.retained_live_graph(&original).is_err());
    assert_eq!(
        changed.changed_live_graph(&original),
        Some(changed.to_json())
    );
}

#[test]
fn live_graph_detects_a_changed_descendant_with_the_same_identity() {
    let mut before = recursive();
    before["allOperators"][2]["outputType"] = json!({
        "class":"DBSPTypeRef","id":6,"type":{"node":5}
    });
    let original = Circuit::from_json(before.clone()).unwrap();
    before["allOperators"][2]["inputs"][1]["operator"]["outputType"]["mayBeNull"] = json!(true);
    let changed = Circuit::from_json(before.clone()).unwrap();
    assert!(changed.retained_live_graph(&original).is_err());
    assert_eq!(changed.changed_live_graph(&original), Some(before));
}

#[test]
fn rejects_dangling_nodes_bad_ports_and_duplicate_definitions() {
    for (path, bad) in [
        ("/allOperators/0/node", json!(555)),
        ("/allOperators/2/inputs/0/outputNumber", json!(0)),
        ("/allOperators/2/inputs/0/outputNumber", json!(-1)),
        ("/allOperators/2/outputType", json!({"node": 9})),
        ("/allOperators/2/id", json!(5)),
        (
            "/allOperators/2/inputs/1/operator/outputType/id",
            json!("5"),
        ),
    ] {
        let mut raw = recursive();
        *raw.pointer_mut(path).unwrap() = bad;
        assert!(Circuit::from_json(raw).is_err(), "{path}");
    }
}

#[test]
fn resolves_dense_and_sparse_ids_in_their_own_namespace() {
    for (first, last) in [(62, 65), (u64::MAX - 3, u64::MAX), (0, u64::MAX)] {
        let graph = json!({
            "class": "DBSPCircuit", "id": first, "declarations": [], "allOperators": [
                {"class": "DBSPConstantOperator", "id": last, "inputs": [],
                 "outputType": {"class": "DBSPTypeTuple", "id": last,
                                "tupFields": [{"node": first + 1}, {"class": "DBSPTypeInteger", "id": first + 1}]}}
            ]
        });
        Circuit::from_json(graph.clone()).unwrap();
        // The root's ID exists only in the outer namespace. The following ID
        // is absent from both, even when it falls inside the bitmap's range.
        for missing in [first, first + 2] {
            let mut invalid = graph.clone();
            invalid["allOperators"][0]["outputType"]["tupFields"][0]["node"] = json!(missing);
            let error = Circuit::from_json(invalid).unwrap_err();
            assert_eq!(
                error.to_string(),
                format!("undefined node Inner({missing})")
            );
        }
    }
}

#[test]
fn coalescing_relocates_sparse_inner_ids_and_keeps_the_outer_namespace_separate() {
    let last = u64::MAX;
    let raw = json!({"class":"DBSPCircuit","id":0,"declarations":[],"allOperators":[
        {"class":"DBSPMapOperator","id":1,"inputs":[],"outputType":{"class":"DBSPTypeZSet","id":1}},
        {"class":"DBSPMapOperator","id":last,"inputs":[],"outputType":{"class":"DBSPTypeZSet","id":last}},
        {"class":"DBSPMapOperator","id":2,"inputs":[{"operator":{"node":last},"outputNumber":0}],
         "outputType":{"node":last}}
    ]});
    let result = Circuit::from_json(raw)
        .unwrap()
        .coalesce_operators(&[(NodeId::Outer(last), NodeId::Outer(1))].into())
        .unwrap();
    let reader = &result.to_json()["allOperators"][1];
    assert_eq!(reader["inputs"][0]["operator"]["node"], 1);
    assert_eq!(
        reader["outputType"],
        json!({"class":"DBSPTypeZSet","id":last})
    );
    assert!(result.node(NodeId::Outer(last)).is_none());
}

#[test]
fn preserves_schema_key_order_embedded_by_the_classic_rust_writer() {
    let schema = r#"{"name":"readings","case_sensitive":false,"fields":[],"foreign_keys":[]}"#;
    let raw: Value = serde_json::from_str(&format!(
        r#"{{"class":"DBSPCircuit","id":0,"metadata":{schema},"declarations":[],"allOperators":[]}}"#
    )).unwrap();
    let encoded = Circuit::from_json(raw).unwrap().to_json();
    assert_eq!(encoded["metadata"].to_string(), schema);
}

#[test]
fn gen2_writer_moves_a_shared_definition_to_its_first_public_use() {
    let raw = json!({
        "class": "DBSPCircuit", "id": 0, "declarations":[], "allOperators": [{
            "class": "DBSPConstantOperator", "id": 1, "inputs": [],
            "outputType": {
                "class": "DBSPTypeTuple", "id": 2,
                "originalStruct": {"class": "DBSPTypeStruct", "id": 3, "fields": [
                    {"class":"Field", "id":4, "type":{"class":"DBSPTypeInteger", "id":5, "width":32}}
                ]},
                "tupFields":[{"node":5}, {"node":5}]
            }
        }]
    });
    let circuit = Circuit::from_json(raw.clone()).unwrap();
    let public = circuit.to_gen2_json().unwrap();
    let mut bytes = Vec::new();
    circuit.write_gen2_json(&mut bytes).unwrap();
    assert_eq!(bytes, serde_json::to_vec(&public).unwrap());
    let ty = &public["allOperators"][0]["outputType"];
    assert!(ty.get("originalStruct").is_none());
    assert_eq!(ty["tupFields"][0]["class"], "DBSPTypeInteger");
    assert_eq!(ty["tupFields"][1], json!({"node":5}));
    assert_eq!(circuit.to_json(), raw);
}

#[test]
fn provenance_uses_separate_identities_for_origins_and_relations() {
    use feldera_sql_ir::provenance::OriginKind;
    let position =
        json!({"start_line_number":1,"start_column":1,"end_line_number":1,"end_column":8});
    let graph = json!({"class":"DBSPCircuit","id":0,"declarations":[],"allOperators":[
        {"class":"DBSPConstantOperator","id":5,"inputs":[],"provenance":{
            "id":2,"kind":"RelSequence","position":position,"positions":[],"children":[
                {"id":0,"kind":"LastRel","position":position,"positions":[position],"relation":{
                    "id":0,"relId":4,"planId":9,"tableScan":false,"text":"r","digest":"d","sql":"SELECT 1","statefulSqlName":null
                }},
                {"id":1,"kind":"IntermediateRel","position":position,"positions":[],"relation":{"ref":0}}
            ]
        }},
        {"class":"DBSPMapOperator","id":6,"inputs":[{"outputNumber":0,"operator":{"node":5}}],"provenance":{"ref":2}}
    ]});
    let circuit = Circuit::from_json(graph.clone()).unwrap();
    let origins = circuit.provenance().unwrap();
    let id = origins.operator_origin(NodeId::Outer(6)).unwrap();
    assert_eq!(Some(id), origins.operator_origin(NodeId::Outer(5)));
    let OriginKind::Sequence(children) = &origins.origin(id).unwrap().kind else {
        panic!("missing chain")
    };
    let OriginKind::Final(relation) = origins.origin(children[0]).unwrap().kind else {
        panic!("missing relation")
    };
    assert_eq!(
        origins.origin(children[1]).unwrap().kind,
        OriginKind::Intermediate(relation)
    );
    assert_eq!(origins.relation(relation).unwrap().plan_id, 9);
    let mut retained = graph.clone();
    retained["allOperators"][0]["provenance"]["children"][0]["relation"] =
        json!({"id":0, "retained":17, "planId":9});
    let wire = serde_json::to_vec(&retained).unwrap();
    assert!(Circuit::from_json_bytes(&wire)
        .unwrap()
        .provenance()
        .is_err());
    let live = Circuit::from_live_json_bytes(&wire).unwrap();
    assert_eq!(live.to_json(), retained);
    assert!(live.provenance().unwrap().relation(relation).is_none());
    let mut invalid = graph;
    invalid["allOperators"][0]["provenance"]["children"][1]["relation"]["ref"] = 1.into();
    assert!(Circuit::from_json(invalid).unwrap().provenance().is_err());
}

#[test]
fn collection_builders_preserve_key_and_element_definition_sites() {
    use feldera_sql_ir::build::{CollectionType, TypeUse};
    let key = json!({"class":"DBSPTypeInteger","id":8,"width":32,"signed":true,"code":"INT32","mayBeNull":false});
    let element = json!({"node":8});
    let collection = CollectionType::IndexedZSet {
        key: TypeUse::try_from(key.clone()).unwrap(),
        element: TypeUse::try_from(element.clone()).unwrap(),
    }
    .into_wire(12, None);
    assert_eq!(
        collection,
        json!({"class":"DBSPTypeIndexedZSet","id":12,"sourceEmpty":true,
        "keyType":key,"elementType":element,"name":"IndexedWSet","code":"INDEXED_ZSET","mayBeNull":false})
    );
    assert!(TypeUse::try_from(json!({"id":1,"class":"DBSPTupleExpression"})).is_err());
}

#[test]
fn edit_checks_new_edges_before_a_node_is_attached() {
    use feldera_sql_ir::{CircuitEditor, ExpressionKind, InnerKind};
    let mut edit = CircuitEditor::new(Circuit::from_json(recursive()).unwrap());
    let missing = NodeId::Inner(4096);
    assert!(edit
        .inner(
            InnerKind::Expression(ExpressionKind::Field),
            [("expression", Field::Array(vec![Field::Definition(missing)]))]
        )
        .is_err());
    assert!(edit
        .derive_inner(NodeId::Inner(5), [("type", Field::Reference(missing))])
        .is_err());
    assert!(edit
        .set_operator_field(NodeId::Outer(2), "outputType", Field::Reference(missing))
        .is_err());
    assert!(edit
        .set_operator_field(
            NodeId::Outer(2),
            "function",
            Field::Reference(NodeId::Inner(5))
        )
        .is_err());
    assert_eq!(edit.finish().unwrap().to_json(), recursive());
}

#[test]
fn coalescing_recursive_deltas_rebuilds_nested_inputs_and_consumer_types() {
    let port = |id| json!({"operator":{"node":id},"outputNumber":0});
    let graph = json!({"class":"DBSPCircuit","id":0,"declarations":[],"allOperators":[
        {"class":"DBSPSourceMultisetOperator","id":1,"inputs":[],
         "outputType":{"class":"DBSPTypeZSet","id":10}},
        {"class":"DBSPNestedOperator","id":2,"inputs":[port(1),port(1)],
         "allOperators":[
           {"class":"DBSPDeltaOperator","id":3,"inputs":[port(1)],"outputType":{"node":10}},
           {"class":"DBSPDeltaOperator","id":4,"inputs":[port(1)],
            "outputType":{"class":"DBSPTypeZSet","id":11}}],
         "internalOutputs":[port(4)]},
        {"class":"DBSPWeightValidatorOperator","id":5,"inputs":[port(2)],"outputType":{"node":11}}
    ]});
    let result = Circuit::from_json(graph)
        .unwrap()
        .coalesce_operators(&[(NodeId::Outer(4), NodeId::Outer(3))].into())
        .unwrap();
    let nested = result.node(NodeId::Outer(2)).unwrap();
    assert_eq!(nested.inputs().count(), 1);
    assert_eq!(
        result.to_json()["allOperators"][1]["internalOutputs"][0],
        port(3)
    );
    assert_eq!(
        result
            .node(NodeId::Outer(5))
            .unwrap()
            .edge("outputType")
            .unwrap(),
        NodeId::Inner(10)
    );
}

#[test]
fn rebuilt_weigh_wraps_the_new_index_value_and_shares_its_output_with_readers() {
    let port = |id| json!({"operator":{"node":id},"outputNumber":0});
    let graph = json!({"class":"DBSPCircuit","id":0,"declarations":[],"allOperators":[
        {"class":"DBSPMapIndexOperator","id":1,"inputs":[],
         "outputType":{"class":"DBSPTypeIndexedZSet","id":10,
           "elementType":{"class":"DBSPTypeTuple","id":11,"sourceEmpty":true}}},
        {"class":"DBSPMapIndexOperator","id":2,"inputs":[],
         "outputType":{"class":"DBSPTypeIndexedZSet","id":12,
           "elementType":{"class":"DBSPTypeTuple","id":13,"sourceEmpty":false}}},
        {"class":"DBSPWeighOperator","id":3,"inputs":[port(2)],
         "outputType":{"class":"DBSPTypeZSet","id":14,"elementType":{"node":13},"sourceEmpty":false}},
        {"class":"DBSPDistinctOperator","id":4,"inputs":[port(3)],"outputType":{"node":14}},
        {"class":"DBSPConstantOperator","id":5,"inputs":[],"outputType":{"node":14}}
    ]});
    let result = Circuit::from_json(graph)
        .unwrap()
        .coalesce_operators(&[(NodeId::Outer(2), NodeId::Outer(1))].into())
        .unwrap();
    let output = |id| {
        result
            .node(NodeId::Outer(id))
            .unwrap()
            .edge("outputType")
            .unwrap()
    };
    assert_ne!(output(3), output(5));
    assert_eq!(output(3), output(4));
    let wrapper = result.node(output(3)).unwrap();
    assert_eq!(wrapper.class(), "DBSPTypeZSet");
    assert_eq!(wrapper.edge("elementType").unwrap(), NodeId::Inner(11));
    assert_eq!(wrapper.data("sourceEmpty"), Some(&Value::Bool(true)));
}

#[test]
fn rebuilt_readers_share_keyed_errors_but_box_each_waterline_separately() {
    use feldera_sql_ir::{CircuitEditor, OutputPort};

    let port = |id, number| json!({"operator":{"node":id},"outputNumber":number});
    let graph = json!({"class":"DBSPCircuit","id":0,"declarations":[],"allOperators":[
        {"class":"DBSPInputMapWithWaterlineOperator","id":1,"inputs":[],
         "lub":{"class":"DBSPClosureExpression","id":10,"type":{
            "class":"DBSPTypeFunction","id":11,"resultType":{
              "class":"DBSPTypeTimestamp","id":12,"mayBeNull":false,"sourceEmpty":true}}}},
        {"class":"DBSPConstantOperator","id":2,"inputs":[],
         "outputType":{"class":"DBSPTypeZSet","id":13}},
        {"class":"DBSPDelayOperator","id":3,"inputs":[port(2,0)],"outputType":{"node":13}},
        {"class":"DBSPDelayOperator","id":4,"inputs":[port(2,0)],"outputType":{"node":13}},
        {"class":"DBSPDelayOperator","id":5,"inputs":[port(2,0)],"outputType":{"node":13}},
        {"class":"DBSPDelayOperator","id":6,"inputs":[port(2,0)],"outputType":{"node":13}}
    ]});
    let mut edit = CircuitEditor::new(Circuit::from_json(graph).unwrap());
    let source = NodeId::Outer(1);
    let errors = edit.type_id(NodeId::Inner(13)).unwrap();
    edit.bind_keyed_error_type(source, errors).unwrap();
    for (reader, number) in [(3, 1), (4, 1), (5, 2), (6, 2)] {
        edit.rewire_inputs(
            NodeId::Outer(reader),
            &[OutputPort {
                operator: source,
                number,
            }],
        )
        .unwrap();
    }
    let circuit = edit.finish().unwrap();
    let output = |id| {
        circuit
            .node(NodeId::Outer(id))
            .unwrap()
            .edge("outputType")
            .unwrap()
    };
    assert_eq!(output(3), errors.into());
    assert_eq!(output(4), errors.into());
    assert_ne!(output(5), output(6));
    let args = |id| {
        let boxed = circuit.node(output(id)).unwrap();
        assert_eq!(boxed.class(), "DBSPTypeTypedBox");
        boxed.edges("typeArgs").unwrap()
    };
    let left = args(5);
    let right = args(6);
    assert_eq!(left[0], NodeId::Inner(12));
    assert_eq!(left[0], right[0]);
    assert_ne!(left[1], right[1]);
    for dynamic in [left[1], right[1]] {
        assert_eq!(
            circuit.node(dynamic).unwrap().data("name"),
            Some(&json!("DynData"))
        );
    }
}

#[test]
fn rebuilt_chains_preserve_declared_inputs_and_construct_map_outputs() {
    let port = |id| json!({"operator":{"node":id},"outputNumber":0});
    let graph = json!({"class":"DBSPCircuit","id":0,"declarations":[],"allOperators":[
        {"class":"DBSPMapIndexOperator","id":1,"inputs":[],
         "outputType":{"class":"DBSPTypeIndexedZSet","id":10}},
        {"class":"DBSPMapIndexOperator","id":2,"inputs":[],
         "outputType":{"class":"DBSPTypeIndexedZSet","id":11}},
        {"class":"DBSPWindowOperator","id":3,"inputs":[port(2),port(1)],"outputType":{"node":11}},
        {"class":"DBSPChainOperator","id":4,"inputs":[port(3)],"kinds":["Filter","Filter"],
         "inputType":null,"outputType":{"node":11}},
        {"class":"DBSPChainOperator","id":5,"inputs":[port(3)],"kinds":["Filter","Filter"],
         "inputType":{"node":11},"outputType":{"node":11}},
        {"class":"DBSPChainOperator","id":6,"inputs":[port(3)],"kinds":["Map","Filter"],
         "inputType":{"node":11},"outputType":{"class":"DBSPTypeZSet","id":12}},
        {"class":"DBSPDistinctOperator","id":7,"inputs":[port(6)],"outputType":{"node":12}},
        {"class":"DBSPChainOperator","id":8,"inputs":[port(7)],"kinds":["Filter","Filter"],
         "inputType":{"node":12},"outputType":{"node":12}}
    ]});
    let result = Circuit::from_json(graph)
        .unwrap()
        .coalesce_operators(&[(NodeId::Outer(2), NodeId::Outer(1))].into())
        .unwrap();
    let ty = |op, field| result.node(NodeId::Outer(op)).unwrap().edge(field).unwrap();
    assert_eq!(ty(3, "outputType"), ty(1, "outputType"));
    assert_eq!(ty(4, "inputType"), ty(3, "outputType"));
    assert_eq!(ty(4, "outputType"), ty(4, "inputType"));
    // Rebuilding an existing chain retains the type from its original prefix.
    assert_eq!(ty(5, "inputType"), NodeId::Inner(11));
    assert_eq!(ty(5, "outputType"), ty(5, "inputType"));
    assert_ne!(ty(6, "outputType"), NodeId::Inner(12));
    assert_eq!(ty(7, "outputType"), ty(6, "outputType"));
    assert_eq!(ty(8, "inputType"), NodeId::Inner(12));
    assert_eq!(ty(8, "outputType"), ty(8, "inputType"));
}

#[test]
fn binary_result_defines_a_shared_operand_type_before_java_reads_it() {
    use feldera_sql_ir::{BinaryOp, CircuitEditor};

    let graph = Circuit::from_json(json!({
        "class":"DBSPCircuit","id":0,"declarations":[],"allOperators":[{
            "class":"DBSPConstantOperator","id":1,"inputs":[],"function":{
                "class":"DBSPVariablePath","id":2,"variable":"offset","type":{
                    "class":"DBSPTypeInteger","id":3,"code":"INT32","width":32,
                    "signed":true,"mayBeNull":false
                }
            }
        }]
    }))
    .unwrap();
    let mut editor = CircuitEditor::new(graph);
    let operand = editor.expression(NodeId::Inner(2)).unwrap();
    let ty = editor.expression_type(operand).unwrap();
    let binary = editor
        .binary_expression(operand.into(), ty, BinaryOp::Sub, operand, operand)
        .unwrap();
    editor
        .set_operator_field(
            NodeId::Outer(1),
            "function",
            Field::Reference(binary.into()),
        )
        .unwrap();
    let wire = editor.finish().unwrap().to_json();
    let binary = &wire["allOperators"][0]["function"];
    assert_eq!(binary["type"]["class"], "DBSPTypeInteger");
    assert_eq!(binary["left"]["type"]["node"], binary["type"]["id"]);
    assert_eq!(binary["right"]["node"], binary["left"]["id"]);
}

#[test]
fn generated_expression_has_a_readable_position_before_finishing_the_edit() {
    use feldera_sql_ir::{provenance::SourceRange, CircuitEditor, ExpressionKind, InnerKind};

    let graph = Circuit::from_json(json!({
        "class": "DBSPCircuit", "id": 0, "declarations": [],
        "allOperators": [{"class": "DBSPConstantOperator", "id": 1, "inputs": []}]
    }))
    .unwrap();
    let operator = NodeId::Outer(1);
    let range = SourceRange {
        start_line_number: 2,
        start_column: 8,
        end_line_number: 2,
        end_column: 12,
    };
    let mut editor = CircuitEditor::new(graph);
    editor.remember_position(operator, range).unwrap();
    let expr = editor
        .inner_at(
            operator,
            InnerKind::Expression(ExpressionKind::NullLiteral),
            [],
        )
        .unwrap();
    let position = editor.node(expr).unwrap().field("position").unwrap();
    assert_eq!(position.source_range().unwrap(), range);
}

#[test]
fn singleton_lookup_preserves_the_original_id_and_later_registrations() {
    use feldera_sql_ir::CircuitEditor;

    let graph = Circuit::from_json(json!({
        "class":"DBSPCircuit","id":0,"declarations":[],"allOperators":[
            {"class":"DBSPConstantOperator","id":1,"inputs":[],"types":[
                {"class":"DBSPTypeBool","id":1,"singleton":true,"mayBeNull":false},
                {"class":"DBSPTypeBool","id":2,"singleton":true,"mayBeNull":false}
            ]}
        ]
    }))
    .unwrap();
    for registered in [None, Some(NodeId::Inner(1))] {
        let mut edit = CircuitEditor::new(graph.clone());
        let original = NodeId::Inner(2);
        edit.derive_inner(original, []).unwrap();
        if let Some(id) = registered {
            edit.register_singleton(id).unwrap();
        }
        let found = edit.bool_type(original, false).unwrap();
        assert_eq!(NodeId::from(found), registered.unwrap_or(original));
    }
}

#[test]
fn a_second_rebuild_follows_edited_inner_edges_in_wire_order() {
    use feldera_sql_ir::CircuitEditor;

    let graph = Circuit::from_json(json!({
        "class":"DBSPCircuit","id":0,"declarations":[],"allOperators":[
            {"class":"DBSPConstantOperator","id":1,"inputs":[],"function":{
                "class":"DBSPTupleExpression","id":2,"fields":[
                    {"class":"DBSPNullLiteral","id":3},{"node":3}
                ]
            }}
        ]
    }))
    .unwrap();
    let mut edit = CircuitEditor::new(graph);
    edit.order_root_operators(&[NodeId::Outer(1)]).unwrap();
    let mut edit = CircuitEditor::new(edit.finish().unwrap());
    let old = NodeId::Inner(3);
    let new = edit.derive_inner(old, []).unwrap();
    let tuple = NodeId::Inner(2);
    edit.rewrite_field_roots(tuple, "fields", |_, _| Ok(new))
        .unwrap();
    let graph = edit.finish().unwrap();
    assert!(graph.node(old).is_none());
    assert_eq!(
        graph.node(tuple).unwrap().array_fields("fields").unwrap(),
        &[Field::Definition(new), Field::Reference(new)]
    );
}

#[test]
fn standalone_rebuild_preserves_deep_shared_expressions() {
    use feldera_sql_ir::{CircuitEditor, ExpressionKind, InnerKind};

    let graph = Circuit::from_json(json!({
        "class":"DBSPCircuit","id":0,"declarations":[],"allOperators":[
            {"class":"DBSPConstantOperator","id":1,"inputs":[]},
            {"class":"DBSPConstantOperator","id":2,"inputs":[]}
        ]
    }))
    .unwrap();
    let mut edit = CircuitEditor::new(graph);
    let leaf = edit
        .inner(InnerKind::Expression(ExpressionKind::NullLiteral), [])
        .unwrap();
    let mut expression = leaf;
    for _ in 0..160 {
        expression = edit
            .inner(
                InnerKind::Expression(ExpressionKind::Clone),
                [("expression", Field::Reference(expression))],
            )
            .unwrap();
    }
    for operator in [NodeId::Outer(1), NodeId::Outer(2)] {
        edit.set_operator_field(operator, "function", Field::Reference(expression))
            .unwrap();
    }
    let graph = edit.finish().unwrap();
    assert_eq!(
        graph.node(NodeId::Outer(1)).unwrap().field("function"),
        Some(&Field::Definition(expression))
    );
    assert_eq!(
        graph.node(NodeId::Outer(2)).unwrap().field("function"),
        Some(&Field::Reference(expression))
    );
    for _ in 0..160 {
        expression = graph.node(expression).unwrap().edge("expression").unwrap();
    }
    assert_eq!(expression, leaf);
}

#[test]
fn edited_structured_data_obeys_wire_identity_and_depth_rules() {
    use feldera_sql_ir::{CircuitEditor, Error, ExpressionKind, InnerKind};

    fn rebuild(data: Value) -> Result<Circuit, Error> {
        let graph = Circuit::from_json(json!({
            "class":"DBSPCircuit","id":0,"declarations":[],
            "allOperators":[{"class":"DBSPConstantOperator","id":1,"inputs":[]}]
        }))?;
        let mut edit = CircuitEditor::new(graph);
        let expr = edit.inner(
            InnerKind::Expression(ExpressionKind::VariablePath),
            [
                ("position", Field::Data(data)),
                ("variable", Field::Data("x".into())),
            ],
        )?;
        edit.set_operator_field(NodeId::Outer(1), "function", Field::Reference(expr))?;
        edit.finish()
    }

    let structured = rebuild(json!({"range":[1,2]})).unwrap();
    let function = structured
        .node(NodeId::Outer(1))
        .unwrap()
        .edge("function")
        .unwrap();
    assert!(matches!(
        structured.node(function).unwrap().field("position"),
        Some(Field::Object(_))
    ));
    let decoded = Circuit::from_json(structured.to_json()).unwrap();
    assert!(structured.matches_json(&decoded.to_json()));
    let NodeId::Inner(id) = function else {
        panic!("expected an expression")
    };

    // A supplied data object cannot introduce another definition of its owner.
    assert!(rebuild(json!({"class":"DBSPVariablePath", "id":id})).is_err());
    assert!(rebuild(json!({"node":999})).is_err());
    let deep = (0..129).fold(Value::Null, |child, _| Value::Array(vec![child]));
    assert!(rebuild(deep).is_err());
}

#[test]
fn byte_decoder_accepts_unordered_fields_and_preserves_exact_numbers() {
    let bytes = br#"{"allOperators":[{"id":1,"class":"DBSPMapOperator","inputs":[
        {"operator":{"node":1},"outputNumber":0}],"numeric":123456789123456789123456789.002}],
        "metadata":{"node":-5},"id":0,"class":"DBSPCircuit","declarations":[]}"#;
    let expected = Circuit::from_json(feldera_sql_ir::parse_json(bytes).unwrap()).unwrap();
    assert_eq!(
        Circuit::from_json_bytes(bytes).unwrap().to_json(),
        expected.to_json()
    );
}

#[test]
fn byte_decoder_checks_keys_including_opaque_metadata_and_requires_complete_input() {
    for bytes in [
        r#"{"class":"DBSPCircuit","id":0,"id":0,"declarations":[],"allOperators":[]}"#,
        r#"{"class":"DBSPCircuit","id":0,"declarations":[],"allOperators":[],"metadata":{"k":1,"k":2}}"#,
        r#"{"class":"DBSPCircuit","id":0,"declarations":[],"allOperators":[{"node":42}]}"#,
        r#"{"class":"DBSPCircuit","id":0,"declarations":[],"allOperators":[]} {}"#,
    ] {
        assert!(
            Circuit::from_json_bytes(bytes.as_bytes()).is_err(),
            "{bytes}"
        );
    }
}
