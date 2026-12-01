//! Lower SQL table rows to the DBSP named struct and its positional tuple.
//! The compiler keeps separate type objects for declarations, streams and
//! column metadata. Those identities remain distinct at the replay boundary.

mod attributes;
mod column_layout;
mod type_declaration;

use super::Error;
pub(super) use column_layout::ColumnLayout;
use column_layout::{field, field_hash, structure, Repr};
use feldera_sql_ir::{build::CollectionType, TypeKind as CircuitType};
use feldera_sql_rel_model::{
    catalog::{CatalogSchema, Name},
    operators::DiagnosticSource,
    source::Origin,
    statements::StatementSource,
    types::{Precision, TimeZone, TypeKind, TypeTable},
};
use serde_json::{json, Value};
pub(super) use type_declaration::declare_record;

pub(super) struct Ids {
    pub(super) operators: feldera_sql_ir::AppendIndex,
    inner: u64,
    operator: u64,
    relations: Vec<usize>,
    scan_schemas: std::collections::HashMap<u32, u32>,
    named_operators: std::collections::HashMap<String, usize>,
    indexed_operators: usize,
    origin: u64,
    pub(super) next_correlation: usize,
    plan: std::collections::HashMap<u32, usize>,
    singletons: std::collections::HashMap<(CircuitType, bool), u64>,
}

impl Ids {
    pub(super) fn after(
        graph: &Value,
        program: &feldera_sql_rel_model::program::Program,
        plan: std::collections::HashMap<u32, usize>,
    ) -> Self {
        fn next(value: &Value) -> u64 {
            match value {
                Value::Object(obj) => obj
                    .get("id")
                    .and_then(Value::as_u64)
                    .map_or(0, |n| n + 1)
                    .max(obj.values().map(next).max().unwrap_or(0)),
                Value::Array(values) => values.iter().map(next).max().unwrap_or(0),
                _ => 0,
            }
        }
        let ops = graph["allOperators"].as_array().expect("system operators");
        // Seed type identities used by the system closures, including ANY
        // used by function paths in user projections.
        let singletons = ops
            .iter()
            .filter_map(|op| {
                let ty = &op["function"]["type"]["resultType"];
                if ty["singleton"] != true {
                    return None;
                }
                let kind = CircuitType::from_wire(ty["class"].as_str()?)?;
                Some(((kind, ty["mayBeNull"].as_bool()?), ty["id"].as_u64()?))
            })
            .collect();
        Self {
            operators: Default::default(),
            scan_schemas: program
                .catalog
                .scans
                .iter()
                .map(|scan| {
                    (
                        scan.relation,
                        program.catalog.tables[scan.table as usize].schema,
                    )
                })
                .collect(),
            named_operators: Default::default(),
            indexed_operators: 0,
            inner: next(graph),
            next_correlation: 0,
            plan,
            relations: relation_ids(program),
            singletons,
            operator: ops
                .iter()
                .filter_map(|n| n["id"].as_u64())
                .max()
                .unwrap_or(0)
                + 1,
            origin: ops
                .iter()
                .map(|n| next(&n["provenance"]))
                .max()
                .unwrap_or(0),
        }
    }

    pub(super) fn plan(&self, relation: u32) -> Result<u64, Error> {
        self.plan
            .get(&relation)
            .map(|&id| id as u64)
            .ok_or_else(|| Error(format!("missing profiler plan for relation {relation}")))
    }

    pub(super) fn relation(&self, id: u32) -> usize {
        self.relations[id as usize]
    }

    pub(super) fn scan_schema(&self, relation: u32) -> Result<usize, Error> {
        self.scan_schemas
            .get(&relation)
            .map(|&id| id as usize)
            .ok_or_else(|| Error(format!("missing catalog schema for scan {relation}")))
    }

    /// Tables and views are appended to the body in declaration order.
    pub(super) fn named_operator(
        &mut self,
        operators: &[Value],
        table: &str,
    ) -> Result<usize, Error> {
        for (offset, op) in operators[self.indexed_operators..].iter().enumerate() {
            let name = match op["class"].as_str() {
                Some("DBSPSourceMultisetOperator" | "DBSPViewDeclarationOperator") => {
                    &op["tableName"]
                }
                Some("DBSPViewOperator") => &op["viewName"],
                _ => continue,
            };
            if let Some(name) = name["name"].as_str() {
                self.named_operators
                    .entry(name.to_owned())
                    .or_insert(self.indexed_operators + offset);
            }
        }
        self.indexed_operators = operators.len();
        self.named_operators
            .get(table)
            .copied()
            .ok_or_else(|| Error(format!("missing input relation {table}")))
    }

    /// Resume wire allocation after a subgraph built in the typed IR arena.
    pub(super) fn after_subgraph(&mut self, last_operator: u64, last_inner: u64) {
        self.operator = self.operator.max(last_operator + 1);
        self.inner = self.inner.max(last_inner + 1);
    }

    pub(super) fn continue_inner_ids(&mut self, circuit: &feldera_sql_ir::Circuit) {
        if let Some(id) = circuit.last_inner_id() {
            self.inner = self.inner.max(id + 1);
        }
    }

    pub(super) fn next_operator(&mut self) -> u64 {
        let id = self.operator;
        self.operator += 1;
        id
    }

    pub(super) fn next_origin(&mut self) -> u64 {
        let id = self.origin;
        self.origin += 1;
        id
    }

    pub(super) fn singleton(&mut self, kind: CircuitType, code: &str, nullable: bool) -> Value {
        if let Some(id) = self.singletons.get(&(kind, nullable)) {
            return json!({"node":id});
        }
        self.singletons.insert((kind, nullable), self.inner);
        let mut ty = self.generated(kind.wire_name());
        if kind == CircuitType::String {
            ty["fixed"] = false.into();
            ty["precision"] = (-1).into();
        }
        ty["singleton"] = true.into();
        ty["code"] = code.into();
        ty["mayBeNull"] = nullable.into();
        ty
    }

    fn next_inner(&mut self) -> u64 {
        let id = self.inner;
        self.inner += 1;
        id
    }

    fn node_header(&mut self, class: &str, source_empty: bool) -> Value {
        let mut fields = serde_json::Map::with_capacity(7);
        fields.insert("class".into(), class.into());
        fields.insert("id".into(), self.next_inner().into());
        fields.insert("sourceEmpty".into(), source_empty.into());
        Value::Object(fields)
    }

    pub(super) fn generated(&mut self, class: &str) -> Value {
        self.node_header(class, true)
    }

    pub(super) fn node(&mut self, class: &str, position: &Value) -> Value {
        let mut node = self.node_header(class, false);
        node["position"] = position.clone();
        node
    }
}

/// The S1 consumer allocates scans in their recorded order, then all other
/// relations in dependency order. An INSERT's VALUES consumes an ID even
/// when it produces no operator in a pipeline.
fn relation_ids(program: &feldera_sql_rel_model::program::Program) -> Vec<usize> {
    let producers = &program.producers.relations;
    let mut ids = vec![usize::MAX; producers.len()];
    for (physical, &scan) in program.table_scan_order.iter().enumerate() {
        ids[scan as usize] = physical;
    }
    let mut next = program.table_scan_order.len();
    let mut stack = Vec::new();
    for root in 0..ids.len() {
        stack.push((root, false));
        while let Some((id, children_done)) = stack.pop() {
            if ids[id] != usize::MAX {
                continue;
            }
            if children_done {
                ids[id] = next;
                next += 1;
            } else {
                stack.push((id, true));
                stack.extend(
                    producers[id]
                        .inputs
                        .iter()
                        .rev()
                        .map(|&i| (i as usize, false)),
                );
            }
        }
    }
    ids
}

pub(super) fn range(line: u32, column: u32, end_line: u32, end_column: u32) -> Value {
    json!({"start_line_number":line, "start_column":column, "end_line_number":end_line, "end_column":end_column})
}

pub(super) fn expression_range(
    position: &feldera_sql_rel_model::expression_objects::ObjectPosition,
) -> Value {
    use feldera_sql_rel_model::expression_objects::ObjectPosition;
    match position {
        ObjectPosition::Present { position, .. } => range(
            position.line,
            position.column,
            position.end_line,
            position.end_column,
        ),
        ObjectPosition::Absent {} => range(0, 0, 0, 0),
    }
}

pub(super) fn location(origin: &Origin) -> Value {
    let [line, column, end_line, end_column] = origin.coordinates();
    range(line, column, end_line, end_column)
}

pub(super) fn name(identifier: &Name) -> Value {
    json!({"name":identifier.name, "isQuoted":identifier.quoted})
}

/// DBSP retains the SQL field names as well as the positional tuple layout.
pub(super) struct RowLayout<'a> {
    schema: &'a CatalogSchema,
    columns: Vec<PhysicalColumn<'a>>,
}

struct PhysicalColumn<'a> {
    name: std::borrow::Cow<'a, Name>,
    layout: ColumnLayout,
    descriptor: Value,
}

impl<'a> RowLayout<'a> {
    pub(super) fn new(schema: &'a CatalogSchema, types: &TypeTable) -> Result<Self, Error> {
        let mut columns = Vec::with_capacity(schema.columns.len());
        let mut used = std::collections::HashSet::new();
        for col in &schema.columns {
            let ty = types
                .column_type(col.ty)
                .ok_or_else(|| Error("unsupported column type".into()))?;
            let descriptor = ty
                .descriptor()
                .ok_or_else(|| Error("unsupported column schema".into()))?;
            let layout = ColumnLayout::lower(&ty)?;
            // Calcite rows can contain duplicate names after a lateral join.
            // DBSP assigns a distinct struct field in encounter order.
            let mut name = std::borrow::Cow::Borrowed(&col.name);
            let mut suffix = 0;
            while !used.insert(name.name.clone()) {
                name.to_mut().name = format!("{}_{suffix}", col.name.name);
                suffix += 1;
            }
            columns.push(PhysicalColumn {
                name,
                layout,
                descriptor,
            });
        }
        Ok(Self { schema, columns })
    }

    pub(super) fn schema(&self) -> &CatalogSchema {
        self.schema
    }

    pub(super) fn tuple_spelling(&self) -> String {
        let fields = self
            .columns
            .iter()
            .map(|col| col.layout.display(Repr::Tuple))
            .collect::<Vec<_>>();
        format!("Tup{}<{}>", fields.len(), fields.join(", "))
    }

    pub(super) fn structure(&self, ids: &mut Ids, position: &Value) -> Value {
        self.struct_type(ids, position, false)
    }

    fn struct_type(&self, ids: &mut Ids, position: &Value, anonymous: bool) -> Value {
        let row_name = if anonymous {
            Name {
                name: String::new(),
                quoted: false,
            }
        } else {
            self.schema.name.clone()
        };
        let repr = if anonymous { Repr::Tuple } else { Repr::Struct };
        let hash = field_hash(
            &row_name.name,
            self.columns
                .iter()
                .map(|col| (col.name.name.as_str(), &col.layout)),
            repr,
        );
        let fields: Vec<_> = self
            .schema
            .columns
            .iter()
            .zip(&self.columns)
            .map(|(col, physical)| {
                let field_position = if anonymous {
                    position.clone()
                } else {
                    location(&col.diagnostic.origin)
                };
                let ty = physical.layout.emit(ids, repr);
                field(ids, &field_position, &physical.name, col.index, ty)
            })
            .collect();
        structure(ids, position, &row_name, fields, hash, false)
    }

    pub(super) fn tuple(&self, ids: &mut Ids, position: &Value, anonymous: bool) -> Value {
        // The Java decoder reads tuple fields before originalStruct and resolves
        // singleton references immediately. Define shared scalar types there first.
        let fields = self.column_types(ids);
        let structure = self.struct_type(ids, position, anonymous);
        let mut tuple = ids.node("DBSPTypeTuple", position);
        tuple["tupFields"] = fields.into();
        tuple["originalStruct"] = structure;
        tuple["code"] = "TUPLE".into();
        tuple["mayBeNull"] = false.into();
        tuple
    }

    pub(super) fn column_types(&self, ids: &mut Ids) -> Vec<Value> {
        self.columns
            .iter()
            .map(|col| col.layout.node(ids))
            .collect()
    }

    pub(super) fn column_layout(&self, index: usize) -> &ColumnLayout {
        &self.columns[index].layout
    }

    pub(super) fn column_type(&self, ids: &mut Ids, index: usize) -> Value {
        self.columns[index].layout.node(ids)
    }

    pub(super) fn matches_scalar(&self, index: usize, ty: &ColumnLayout) -> bool {
        self.columns[index].layout.same_scalar_type(ty)
    }

    pub(super) fn descriptors(&self) -> impl Iterator<Item = &Value> {
        self.columns.iter().map(|col| &col.descriptor)
    }
}

pub(super) fn stream_type(ids: &mut Ids, element: Value, position: &Value) -> Result<Value, Error> {
    let element = element
        .try_into()
        .map_err(|e: feldera_sql_ir::Error| Error(e.to_string()))?;
    Ok(CollectionType::ZSet { element }.into_wire(ids.next_inner(), Some(position)))
}

pub(super) fn statement_position(source: &StatementSource) -> Value {
    let position = &source.position;
    range(
        position.line,
        position.column,
        position.end_line,
        position.end_column,
    )
}

/// The public schema retains the requested precision. DBSP represents all
/// TIME and TIMESTAMP values at the runtime's fixed precision.
pub(super) fn precision_warnings(
    column_types: impl IntoIterator<Item = feldera_sql_rel_model::TypeId>,
    types: &TypeTable,
    position: &Value,
    context: &Value,
    seen: &mut std::collections::HashSet<(&'static str, u32)>,
    messages: &mut Vec<Value>,
) {
    let mut pending: Vec<_> = column_types.into_iter().collect();
    pending.reverse();
    let mut visited = std::collections::HashSet::new();
    while let Some(id) = pending.pop() {
        if !visited.insert(id) {
            continue;
        }
        let (name, requested, runtime) = match types.types[id.0 as usize].kind {
            TypeKind::Row { ref fields, .. } => {
                pending.extend(fields.iter().rev().map(|field| field.ty));
                continue;
            }
            TypeKind::Array { element, .. } => {
                pending.push(element);
                continue;
            }
            TypeKind::Map { key, value } => {
                pending.extend([value, key]);
                continue;
            }
            TypeKind::Time {
                precision: Precision::Specified(n),
                zone: TimeZone::None,
            } => ("TIME", n, 9),
            TypeKind::Timestamp {
                precision: Precision::Specified(n),
                zone: TimeZone::None,
            } => ("TIMESTAMP", n, 6),
            _ => continue,
        };
        if requested != runtime && seen.insert((name, requested)) {
            messages.push(json!({
                "context":context, "range":position, "warning":true, "continuation":false,
                "type":format!("{name} precision ignored"),
                "message":format!("{name} precision is always {name}({runtime}); specified precision {requested} is ignored")
            }));
        }
    }
}

pub(super) fn lower(
    schema: &CatalogSchema,
    program: &feldera_sql_rel_model::program::Program,
    source: &StatementSource,
    identifier: Option<&DiagnosticSource>,
    ids: &mut Ids,
    diagnostics: &mut Value,
) -> Result<(Value, Value), Error> {
    let position = statement_position(source);
    let table_name = name(&schema.name);
    let layout = RowLayout::new(schema, &program.table.type_table)?;
    let original = layout.structure(ids, &position);
    let tuple = layout.tuple(ids, &position, false);
    let output = stream_type(ids, tuple, &position)?;
    let settings = schema
        .table_properties()
        .map_err(|err| Error(err.message()))?;
    if let Some(warning) = schema.connector_warning(&settings) {
        let diagnostics_context = diagnostics["context"].clone();
        diagnostics["messages"].as_array_mut().expect("system diagnostics").push(json!({
            "context": diagnostics_context, "range": location(&warning.range),
            "warning":true, "continuation":false, "type":warning.category, "message":warning.message,
        }));
    }
    let mut fields = Vec::new();
    let mut columns = Vec::new();
    for (col, physical) in schema.columns.iter().zip(&layout.columns) {
        let (ty, descriptor) = (&physical.layout, &physical.descriptor);
        let mut field = json!({
            "name": col.name.name,
            "case_sensitive": col.name.quoted,
            "columntype": descriptor,
        });
        let mut column = json!({
            "name": name(&col.name),
            "position": location(&col.diagnostic.origin),
            "type": ty.node(ids),
            "isPrimaryKey": col.primary_key,
            "interned": false,
        });
        if settings.skip_unused_columns().is_some() {
            column["unused"] = col.unused.into();
        }
        attributes::lower(program, ids, schema, col, &mut field, &mut column)?;
        field["unused"] = false.into();
        fields.push(field);
        columns.push(column);
    }
    // The classic printer embeds this JSON verbatim in the generated Rust workspace.
    let mut metadata = json!({
        "name": schema.name.name, "case_sensitive": schema.name.quoted,
        "fields": fields,
    });
    let key = schema.primary_key();
    if !key.is_empty() {
        metadata["primary_key"] = json!(key);
    }
    if let Some(properties) = schema.public_properties() {
        metadata["properties"] = properties;
    }
    metadata["materialized"] = settings.materialized.into();
    metadata["foreign_keys"] = json!([]);
    let mut operator = json!({
        "class": if identifier.is_some() { "DBSPSourceMultisetOperator" } else { "DBSPViewDeclarationOperator" }, "id": ids.operator,
        "provenance": {
            "id": ids.origin, "kind": "RelAnd", "position": range(0, 0, 0, 0),
            "positions": [], "children": [],
        },
        "annotations": [], "inputs": [],
        "originalRowType": original, "outputType": output,
        "tableName": table_name, "sourceNamePosition": identifier.map_or_else(|| range(0,0,0,0), |id| location(&id.origin)),
        "sourceNameEmpty": identifier.is_none_or(|id| id.empty),
        "metadata": {
            "tableName": table_name, "materialized": settings.materialized,
            "changes": if settings.append_only { "AppendOnly" } else { "Unrestricted" },
            "foreignKeys": [], "columnMetadata": columns,
        },
    });
    if let Some(size) = settings.expected_size {
        operator["metadata"]["expected_size"] = size.into();
    }
    if let Some(skip) = settings.skip_unused_columns() {
        operator["metadata"]["skip_unused_columns"] = skip.into();
    }
    ids.operator += 1;
    ids.origin += 1;
    Ok((operator, metadata))
}
