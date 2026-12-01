//! Lower view definitions and attach sinks for public outputs.

mod recursive;

use super::{
    source_table::{name, statement_position, Ids, RowLayout},
    Error,
};
use feldera_sql_rel_model::{
    catalog::CatalogSchema,
    program::Program,
    relation_properties::Properties,
    statements::{Statement, StatementSource, ViewKind},
    types::{Field, TypeKind},
};
use serde_json::{json, Value};
use std::{borrow::Cow, collections::HashMap, rc::Rc};

/// An inner definition and an earlier use both identify the same arena node.
pub(super) fn reference(node: &Value) -> Result<Value, Error> {
    let id = node
        .get("id")
        .or_else(|| node.get("node"))
        .and_then(Value::as_u64)
        .ok_or_else(|| Error("expected an inner circuit node".into()))?;
    Ok(json!({"node":id}))
}

fn identity(ids: &mut Ids, any: &Value) -> Value {
    let mut ty = ids.generated("DBSPTypeFunction");
    ty["resultType"] = any.clone();
    ty["parameterTypes"] = json!([any]);
    ty["code"] = "FUNCTION".into();
    ty["mayBeNull"] = false.into();
    let mut param = ids.generated("DBSPParameter");
    param["type"] = any.clone();
    param["name"] = "t".into();
    let mut body = ids.generated("DBSPVariablePath");
    body["type"] = any.clone();
    body["variable"] = "t".into();
    let mut closure = ids.generated("DBSPClosureExpression");
    closure["type"] = ty;
    closure["parameters"] = Value::Array(vec![param]);
    closure["body"] = body;
    closure
}

pub(super) fn plan_id(checkpoint: &Value, view: &str) -> Result<u64, Error> {
    checkpoint["calcite_plan"][view]["rels"]
        .as_array()
        .and_then(|rels| rels.last())
        .and_then(|rel| rel["id"].as_u64())
        .ok_or_else(|| Error(format!("missing plan for {view}")))
}

pub(super) fn restore_system_scan(checkpoint: &mut Value, program: &Program) -> Result<(), Error> {
    use feldera_sql_rel_model::statements::Statement;
    let system = program
        .statements
        .iter()
        .find_map(|s| match s {
            Statement::CreateView {
                name, source, root, ..
            } if !source.visible && name.name == "error_view" => Some(root.relation),
            _ => None,
        })
        .ok_or_else(|| Error("missing system view in S1".into()))?;
    let id = program
        .table_scan_order
        .iter()
        .position(|&id| id == system)
        .ok_or_else(|| Error("missing system scan allocation".into()))?;
    let plan = plan_id(checkpoint, "error_view")?;
    let operators = checkpoint["circuit"]["allOperators"]
        .as_array_mut()
        .expect("system operators");
    let source = operators
        .iter_mut()
        .find(|op| op["tableName"]["name"] == "feldera_error_table")
        .ok_or_else(|| Error("missing system source".into()))?;
    let origin = &mut source["provenance"]["children"][0]["relation"];
    origin["relId"] = id.into();
    origin["planId"] = plan.into();
    Ok(())
}

struct Scan<'a> {
    relation_id: u32,
    namespace: &'a str,
    table: &'a str,
    alias: &'a str,
    physical_id: usize,
    input: Cow<'a, CatalogSchema>,
    fields: Option<Vec<super::projection::Field>>,
    predicate: Option<(u32, super::filter::Predicate)>,
}

fn resolve_scan<'a>(
    program: &'a Program,
    ids: &Ids,
    root: u32,
    schema: &CatalogSchema,
) -> Result<Scan<'a>, Error> {
    let (input_relation, fields) = super::projection::projected_fields(program, root, schema)?;
    let (scan_id, predicate) = super::filter::Predicate::resolve(program, input_relation)?;
    let relation = &program.properties.relations[scan_id as usize];
    let Properties::Scan { name: path } = &relation.fields else {
        return Err(Error("query lowering requires a direct table scan".into()));
    };
    let [namespace, table_name] = path.as_slice() else {
        return Err(Error("expected a schema-qualified scan".into()));
    };
    let [hint] = relation.metadata.hints.as_slice() else {
        return Err(Error("expected a single alias hint on the scan".into()));
    };
    let [alias] = hint.list.as_slice() else {
        return Err(Error("expected one scan alias".into()));
    };
    if namespace != "schema"
        || hint.name != "alias"
        || !hint.options.is_empty()
        || !hint.inherit_path.is_empty()
        || !relation.metadata.traits.is_empty()
        || alias != table_name && !alias.chars().all(|c| c.is_alphanumeric() || c == '_')
        || !table_name
            .strip_suffix("-decl")
            .unwrap_or(table_name)
            .chars()
            .all(|c| c.is_alphanumeric() || c == '_')
    {
        return Err(Error("unsupported scan or view metadata".into()));
    }
    let physical_id = ids.relation(scan_id);
    let input = &program.catalog.schemas[ids.scan_schema(scan_id)?];
    if schema.columns.len() != fields.as_ref().map_or(input.columns.len(), Vec::len)
        || schema.columns.iter().enumerate().any(|(i, output)| {
            let index = match fields.as_ref().map(|fields| &fields[i]) {
                None => i,
                Some(super::projection::Field::Column(i)) => *i,
                Some(_) => return false,
            };
            input
                .columns
                .get(index)
                .is_none_or(|input| input.ty != output.ty)
        })
    {
        return Err(Error("view fields differ from projection".into()));
    }
    let row = program.producers.relations[scan_id as usize].row;
    let TypeKind::Row {
        fields: scan_fields,
        ..
    } = &program.table.type_table.types[row.0 as usize].kind
    else {
        return Err(Error("table scan requires a row type".into()));
    };
    Ok(Scan {
        relation_id: scan_id,
        namespace,
        table: table_name,
        alias,
        physical_id,
        input: stream_schema(input, scan_fields)?,
        fields,
        predicate: predicate.map(|p| (input_relation, p)),
    })
}

impl Scan<'_> {
    fn relation(&self, schema: &CatalogSchema, position: &Value, user_plan_id: u64) -> Value {
        let Scan {
            namespace,
            table: table_name,
            alias,
            physical_id,
            ..
        } = self;
        json!({
            "id":physical_id, "relId":physical_id, "planId":user_plan_id, "tableScan":true,
            "digest":format!("LogicalTableScan.(table=[{namespace}, {table_name}],hints=[[alias inheritPath:[] options:[{alias}]]])"),
            "text":format!("LogicalTableScan(table=[[{namespace}, {table_name}]], hints=[[[alias inheritPath:[] options:[{alias}]]]])"),
            "sql":format!("SELECT *\nFROM `{namespace}`.`{table_name}`\n/*+ `alias`('{alias}') */"),
            "statefulSqlName":null, "origin":{"name":schema.name.name,"caseSensitive":schema.name.quoted,"position":position}
        })
    }
}

#[derive(Clone)]
pub(super) struct Stream {
    pub select: Option<super::select_sql::SelectSql>,
    /// Full relational record for composing the parent operator's provenance.
    pub origin: Value,
    pub operator: Value,
    pub output_type: Value,
    pub relation: Value,
}

pub(super) fn scan_stream(
    checkpoint: &mut Value,
    program: &Program,
    ids: &mut Ids,
    schema: &CatalogSchema,
    root: u32,
    source: &StatementSource,
) -> Result<Stream, Error> {
    let scan = resolve_scan(program, ids, root, schema)?;
    let user_plan_id = ids.plan(root)?;
    let mut generated = checkpoint["next_generated_name"]
        .as_u64()
        .ok_or_else(|| Error("missing generated name counter".into()))?;
    let scan_plan_id = ids.plan(scan.relation_id)?;
    let graph = &mut checkpoint["circuit"];
    let operators = graph["allOperators"]
        .as_array_mut()
        .expect("system operators");
    let table_name = scan.table;
    let input_index = ids.named_operator(operators, table_name)?;
    let input = &mut operators[input_index];
    let position = statement_position(source);
    let mut input_origin = scan.relation(schema, &position, scan_plan_id);
    let mut relation = if input["class"] != "DBSPViewOperator" {
        let position = input["sourceNamePosition"].clone();
        let positions = if input["sourceNameEmpty"] == true {
            Vec::new()
        } else {
            vec![position.clone()]
        };
        let children = input["provenance"]["children"]
            .as_array_mut()
            .expect("source origins");
        // RelAnd writes table reads in Calcite allocation order. A right join
        // can visit the second alias of the same table before the first.
        let index = children.partition_point(|child| {
            child["relation"]["relId"]
                .as_u64()
                .is_some_and(|id| id < scan.physical_id as u64)
        });
        if children
            .get(index)
            .and_then(|child| child["relation"]["relId"].as_u64())
            != Some(scan.physical_id as u64)
        {
            children.insert(
                index,
                json!({
                    "id":ids.next_origin(), "kind":"LastRel", "position":position,
                    "positions":positions, "relation":input_origin
                }),
            );
        }
        json!({"ref": scan.physical_id})
    } else {
        // Reading a previously declared view reuses its operator. Its first
        // consumer owns the scan origin when the scan itself is the view root.
        input_origin.clone()
    };
    let mut output_type = reference(&input["outputType"])?;
    let mut source_id = input["id"].clone();
    if let Some((filter, predicate)) = &scan.predicate {
        let relation_id = ids.relation(*filter);
        relation = json!({"ref":relation_id});
        let layout = RowLayout::new(&scan.input, &program.table.type_table)?;
        input_origin =
            predicate.relation(&scan.input, &input_origin, relation_id, ids.plan(*filter)?)?;
        let closure = predicate.closure(ids, &layout, generated)?;
        generated += 1;
        let filter_id = super::filter::Predicate::append_operator(
            operators,
            ids,
            &source_id,
            &output_type,
            &input_origin,
            closure,
        );
        source_id = filter_id.into();
    }
    let mut select =
        super::select_sql::SelectSql::scan(&input_origin, &scan.input, scan.predicate.is_some())?;
    if let Some(fields) = &scan.fields {
        let projection = super::projection::Projection {
            input: &scan.input,
            output: schema,
            fields,
        };
        select.project(&projection)?;
        let relation_id = ids.relation(root);
        relation = json!({"ref":relation_id});
        let identity = fields.len() == scan.input.columns.len()
            && fields.iter().enumerate().all(|(i, field)| {
                matches!(field, super::projection::Field::Column(index) if *index == i)
                    && scan.input.columns[i].name.name == schema.columns[i].name.name
            });
        let sql = select.render_sql(schema, !identity)?;
        input_origin = projection.with_sql(&input_origin, relation_id, user_plan_id, sql)?;
        let map = projection.map(program, ids, &source_id, input_origin.clone(), generated)?;
        generated += 1;
        output_type = reference(&map["outputType"])?;
        source_id = map["id"].clone();
        operators.push(map);
    }
    checkpoint["next_generated_name"] = generated.into();
    Ok(Stream {
        select: Some(select),
        origin: input_origin,
        operator: source_id,
        output_type,
        relation,
    })
}

/// The stream carries the producer's field names. A SELECT may repeat a
/// name, and a view's explicit column list may rename the public output.
pub(super) fn stream_schema<'a>(
    schema: &'a CatalogSchema,
    fields: &[Field],
) -> Result<Cow<'a, CatalogSchema>, Error> {
    if schema.columns.len() != fields.len() {
        return Err(Error("stream width differs from its output schema".into()));
    }
    let mut result = Cow::Borrowed(schema);
    for (i, field) in fields.iter().enumerate() {
        let column = &schema.columns[i];
        if column.ty != field.ty {
            return Err(Error("stream field requires a type conversion".into()));
        }
        let quoted = field.name.name != field.name.name.to_lowercase();
        if column.name.name != field.name.name || column.name.quoted != quoted {
            let name = &mut result.to_mut().columns[i].name;
            name.name.clone_from(&field.name.name);
            name.quoted = quoted;
        }
    }
    Ok(result)
}

pub(super) fn lower(
    checkpoint: &mut Value,
    program: &Program,
    ids: &mut Ids,
    statement: &Statement,
    declared: Option<&CatalogSchema>,
) -> Result<(), Error> {
    let Statement::CreateView {
        schema,
        view_kind: kind,
        root,
        source,
        ..
    } = statement
    else {
        return Err(Error("expected a view definition".into()));
    };
    let schema = &program.catalog.schemas[*schema as usize];
    let kind = *kind;
    if !root.hints.is_empty()
        || !root.collation.is_empty()
        || !matches!(
            root.kind.as_str(),
            "SELECT" | "VALUES" | "UNION" | "INTERSECT" | "EXCEPT" | "WITH"
        )
        || schema
            .properties
            .iter()
            .flatten()
            .any(|p| p.name != "connectors")
        || schema
            .columns
            .iter()
            .any(|c| c.primary_key || c.unused || c.lateness.is_some() || c.default_value.is_some())
    {
        return Err(Error("unsupported view metadata".into()));
    }
    if root.fields.len() != schema.columns.len() {
        return Err(Error("view column count differs from SELECT output".into()));
    }
    if root
        .fields
        .iter()
        .enumerate()
        .any(|(i, f)| f.index as usize != i)
    {
        return Err(Error("view fields are out of projection order".into()));
    }
    let row = program.producers.relations[root.relation as usize].row;
    let TypeKind::Row { fields, .. } = &program.table.type_table.types[row.0 as usize].kind else {
        return Err(Error("view input requires a row type".into()));
    };
    let query_schema = stream_schema(schema, fields)?;
    let mut query = Query::new(program, source, ids.next_correlation, root.relation)?;
    let mut stream = query.build(checkpoint, ids, &query_schema, root.relation, false)?;
    ids.next_correlation = query.next_correlation.get();
    let layout = RowLayout::new(schema, &program.table.type_table)?;
    let position = statement_position(source);
    let (structure, map_origin) = if let Some(declared) = declared {
        let declared = RowLayout::new(declared, &program.table.type_table)?;
        let (structure, origin) = recursive::cast_to_declaration(
            checkpoint,
            ids,
            &layout,
            &declared,
            &mut stream,
            &position,
        )?;
        (structure, Some(origin))
    } else {
        (layout.structure(ids, &position), None)
    };
    let Stream {
        operator: source_id,
        output_type,
        relation,
        ..
    } = stream;
    let graph = &mut checkpoint["circuit"];
    let operators = graph["allOperators"]
        .as_array_mut()
        .expect("system operators");
    let system_view = operators
        .iter()
        .find(|op| op["class"] == "DBSPViewOperator" && op["metadata"]["system"] == true)
        .ok_or_else(|| Error("missing system view".into()))?;
    let any = reference(&system_view["function"]["type"]["resultType"])?;
    let mut columns = Vec::with_capacity(schema.columns.len());
    let mut sink_columns = Vec::new();
    for (column, ty) in schema.columns.iter().zip(layout.column_types(ids)) {
        let mut metadata = json!({"position":position,"viewName":name(&schema.name),
                                  "columnName":name(&column.name)});
        if kind != ViewKind::Local {
            let mut sink = metadata.clone();
            sink["type"] = reference(&ty)?;
            sink_columns.push(sink);
        }
        metadata["type"] = ty;
        columns.push(metadata);
    }
    let properties = schema.public_properties();
    let with_properties = |mut relation: Value| {
        if let Some(properties) = &properties {
            relation["properties"] = properties.clone();
        }
        relation
    };
    let recursive = declared.is_some();
    let metadata = |columns| {
        let mut view = json!({"viewName":name(&schema.name),"viewKind":kind,
                              "emitFinalColumn":-1,"recursive":recursive,"system":false});
        view["columns"] = Value::Array(columns);
        with_properties(view)
    };
    let view_id = ids.next_operator();
    let origin = |id: u64, kind: &str, relation: &Value| json!({"id":id,"kind":kind,"position":position,"positions":[position],"relation":relation});
    let relation_ref = json!({"ref":relation.get("ref").unwrap_or(&relation["id"])});
    let row_ref = reference(&structure)?;
    let view_origin = match (kind, map_origin) {
        (ViewKind::Local, _) => origin(ids.next_origin(), "LastRel", &relation),
        (_, Some(id)) => json!({"ref":id}),
        _ => origin(ids.next_origin(), "IntermediateRel", &relation),
    };
    let mut view = json!({"class":"DBSPViewOperator","id":view_id,"annotations":[]});
    view["provenance"] = view_origin;
    view["inputs"] = json!([{"outputNumber":0,"operator":{"node":source_id}}]);
    view["originalRowType"] = structure;
    view["outputType"] = output_type.clone();
    view["function"] = identity(ids, &any);
    view["viewName"] = name(&schema.name);
    view["query"] = source.statement_text.clone().into();
    view["metadata"] = metadata(columns);
    operators.push(view);
    if kind == ViewKind::Local {
        return Ok(());
    }
    let mut sink = json!({"class":"DBSPSinkOperator","id":ids.next_operator(),"annotations":[],
        "provenance":origin(ids.next_origin(),"LastRel",&relation_ref),"inputs":[{"outputNumber":0,"operator":{"node":view_id}}],
        "originalRowType":row_ref,"outputType":output_type,"viewName":name(&schema.name),
        "query":source.statement_text});
    sink["metadata"] = metadata(sink_columns);
    operators.push(sink);
    let fields = schema
        .columns
        .iter()
        .zip(layout.descriptors())
        .map(|(column, descriptor)| {
            json!({"name":column.name.name,"case_sensitive":column.name.quoted,
               "columntype":descriptor,"unused":false})
        })
        .collect();
    let mut output = json!({"name":schema.name.name,"case_sensitive":schema.name.quoted});
    output["fields"] = Value::Array(fields);
    let mut output = with_properties(output);
    output["materialized"] = (kind == ViewKind::Materialized).into();
    graph["metadata"]["outputs"]
        .as_array_mut()
        .expect("system outputs")
        .push(output);
    Ok(())
}

/// One relational DAG per view. Each reference to a shared input uses its first
/// circuit operator and provenance, including across the two sides of a join.
pub(super) struct Query<'a> {
    // The reference printer allocates a new correlation ID on each traversal.
    pub(super) next_correlation: std::cell::Cell<usize>,
    pub(super) program: &'a Program,
    pub(super) rank_bounds: super::window::RankBounds,
    source: &'a StatementSource,
    streams: HashMap<u32, Rc<Stream>>,
    pub(super) nested_set_sql: HashMap<u32, String>,
}

impl<'a> Query<'a> {
    pub(super) fn producer(&self, relation: u32) -> Result<&Stream, Error> {
        self.streams
            .get(&relation)
            .map(Rc::as_ref)
            .ok_or_else(|| Error(format!("missing lowered input {relation}")))
    }

    fn new(
        program: &'a Program,
        source: &'a StatementSource,
        next_correlation: usize,
        root: u32,
    ) -> Result<Self, Error> {
        Ok(Self {
            rank_bounds: super::window::RankBounds::find(program, root)?,
            program,
            source,
            streams: HashMap::new(),
            next_correlation: std::cell::Cell::new(next_correlation),
            nested_set_sql: HashMap::new(),
        })
    }

    pub(super) fn input(
        &mut self,
        checkpoint: &mut Value,
        ids: &mut Ids,
        schema: &CatalogSchema,
        root: u32,
    ) -> Result<Rc<Stream>, Error> {
        self.shared(checkpoint, ids, schema, root, false)
    }

    pub(super) fn set_operand(
        &mut self,
        checkpoint: &mut Value,
        ids: &mut Ids,
        schema: &CatalogSchema,
        root: u32,
    ) -> Result<Rc<Stream>, Error> {
        self.shared(checkpoint, ids, schema, root, true)
    }

    fn shared(
        &mut self,
        checkpoint: &mut Value,
        ids: &mut Ids,
        schema: &CatalogSchema,
        root: u32,
        set_operand: bool,
    ) -> Result<Rc<Stream>, Error> {
        let mut stream = match self.streams.get(&root) {
            Some(stream) => Rc::clone(stream),
            None => {
                let stream = Rc::new(self.build(checkpoint, ids, schema, root, set_operand)?);
                self.streams.insert(root, Rc::clone(&stream));
                stream
            }
        };
        if stream.select.as_ref().is_some_and(|s| s.has_lateral) {
            Rc::make_mut(&mut stream).select = Some(self.select_in_scope(root, schema, 0)?);
        }
        Ok(stream)
    }

    fn build(
        &mut self,
        checkpoint: &mut Value,
        ids: &mut Ids,
        schema: &CatalogSchema,
        root: u32,
        set_operand: bool,
    ) -> Result<Stream, Error> {
        let program = self.program;
        match program.properties.relations[root as usize].fields {
            Properties::Window { .. } => super::window::lower(checkpoint, self, ids, schema, root),
            Properties::Uncollect { .. } => {
                super::uncollect::lower(checkpoint, self, ids, schema, root)
            }
            Properties::Values { .. } => {
                super::values::lower(checkpoint, program, ids, schema, root, self.source)
            }
            Properties::Project { .. }
                if set_operand || super::projection::has_relational_input(program, root) =>
            {
                super::projection::over_input(
                    checkpoint,
                    program,
                    ids,
                    schema,
                    root,
                    |checkpoint, ids, schema, input| {
                        self.shared(checkpoint, ids, schema, input, set_operand)
                    },
                )
            }
            Properties::Aggregate { .. } => {
                super::grouping::lower(checkpoint, self, ids, schema, root)
            }
            Properties::Filter { .. }
                if set_operand || super::filter::over_relation(program, root) =>
            {
                super::filter::lower_over_input(
                    self.rank_bounds.filters.contains(&root),
                    checkpoint,
                    program,
                    ids,
                    schema,
                    root,
                    |checkpoint, ids, schema, input| {
                        self.shared(checkpoint, ids, schema, input, set_operand)
                    },
                )
            }
            Properties::Join { .. } => super::join::lower(checkpoint, self, ids, schema, root),
            Properties::Set { all } => {
                super::set::lower(checkpoint, self, ids, schema, root, all, set_operand)
            }
            _ => scan_stream(checkpoint, program, ids, schema, root, self.source),
        }
    }
}
