//! Lower a relational projection to a DBSP map. The closure shares its
//! parameter across field reads and retains the anonymous Calcite row types.

mod array;
mod array_slice;
mod array_transform;
mod computed;
mod date_diff;
mod field;
mod interval_count;
mod literal;
mod regex;
mod split;
mod temporal;
mod text_function;
pub(super) use computed::{Computed, Operand};
pub(super) use field::{Field, aliased, quote};

use super::{
    Error,
    source_table::{Ids, RowLayout, stream_type},
    view::reference,
};
use feldera_sql_rel_model::{
    catalog::CatalogSchema, program::Program, relation_properties::Properties,
};
use serde_json::{Value, json};

fn line_suffix(range: &Value) -> String {
    let start = range["start_line_number"].as_u64().unwrap_or(0);
    let end = range["end_line_number"].as_u64().unwrap_or(0);
    match (start, end) {
        (0, _) => String::new(),
        _ if start == end => format!("#{start}"),
        _ => format!("#{start}-{end}"),
    }
}

/// Calcite renders warning operands against the enclosing projection's output row.
fn diagnostic_column(
    program: &Program,
    row: feldera_sql_rel_model::TypeId,
    index: usize,
) -> Result<String, Error> {
    let feldera_sql_rel_model::types::TypeKind::Row { fields, .. } =
        &program.table.type_table.types[row.0 as usize].kind
    else {
        return Err(Error("expected a projection row".into()));
    };
    fields
        .get(index)
        .map(|field| quote(&field.name.name))
        .ok_or_else(|| Error("column outside projection row".into()))
}

pub(super) fn expressions(
    program: &Program,
    root: u32,
) -> Result<&[feldera_sql_rel_model::expressions::ExprId], Error> {
    // Binding numbers and sorts relation uses by relation ID. A detached
    // checkpoint may use a different order or several evaluation environments.
    // Program validation checks that all uses of a relation have the same roots.
    let uses = &program.expressions.relation_uses;
    uses.get(root as usize)
        .filter(|site| site.relation == root)
        .or_else(|| uses.iter().find(|site| site.relation == root))
        .map(|site| site.roots.as_slice())
        .ok_or_else(|| Error("missing relation expressions".into()))
}

/// Compile expression diagnostics in the same input-first order as the relations.
pub(super) fn view_expression_warnings(
    program: &Program,
    root: u32,
    context: &Value,
    precision_warnings: &mut std::collections::HashSet<(&'static str, u32)>,
    messages: &mut Vec<Value>,
) -> Result<(), Error> {
    let mut pending = vec![(root, false)];
    let mut visited = std::collections::HashSet::new();
    while let Some((relation, inputs_done)) = pending.pop() {
        if inputs_done {
            let [input] = program.producers.relations[relation as usize].inputs.as_slice() else {
                return Err(Error("projection or filter requires one input".into()));
            };
            expression_warnings(
                program,
                expressions(program, relation)?,
                program.producers.relations[*input as usize].row,
                context,
                precision_warnings,
                messages,
            )?;
        } else if visited.insert(relation) {
            if matches!(
                program.properties.relations[relation as usize].fields,
                Properties::Project { .. } | Properties::Filter { .. }
            ) {
                pending.push((relation, true));
            }
            pending.extend(
                program.producers.relations[relation as usize]
                    .inputs
                    .iter()
                    .rev()
                    .map(|&input| (input, false)),
            );
        }
    }
    Ok(())
}

/// ExpressionCompiler converts each result type before visiting the operands
/// and checks function-specific arguments after those visits.
pub(super) fn expression_warnings(
    program: &Program,
    roots: &[feldera_sql_rel_model::expressions::ExprId],
    row: feldera_sql_rel_model::TypeId,
    context: &Value,
    precision_warnings: &mut std::collections::HashSet<(&'static str, u32)>,
    messages: &mut Vec<Value>,
) -> Result<(), Error> {
    use feldera_sql_rel_model::expression_objects::ObjectKind;
    enum Visit {
        Enter,
        LeaveCall,
    }
    let mut pending: Vec<_> = roots.iter().rev().map(|&id| (id, Visit::Enter)).collect();
    let mut visited = std::collections::HashSet::new();
    while let Some((id, visit)) = pending.pop() {
        let expr = &program.expressions.expressions[id.0 as usize];
        match visit {
            Visit::Enter if visited.insert(id.0) => {
                super::source_table::precision_warnings(
                    [expr.ty],
                    &program.table.type_table,
                    &super::source_table::expression_range(&expr.position),
                    context,
                    precision_warnings,
                    messages,
                );
                if let ObjectKind::Call { arguments, .. } = &expr.kind {
                    // Java lowers a call with SQL NULL result type directly to
                    // a NULL literal, before visiting any of its arguments.
                    if matches!(
                        program.table.type_table.types[expr.ty.0 as usize].kind,
                        feldera_sql_rel_model::types::TypeKind::Null {}
                    ) {
                        continue;
                    }
                    pending.push((id, Visit::LeaveCall));
                    pending.extend(arguments.iter().rev().map(|&id| (id, Visit::Enter)));
                }
            }
            Visit::LeaveCall => {
                if let Some(call) = array_transform::ArrayCall::resolve(program, expr)? {
                    call.warn(program, row, context, messages);
                }
                text_function::check_arguments(program, expr, context, messages);
                computed::warn_duplicate_keys(program, id, context, messages)?;
                computed::warn_map_lookup(program, row, id, context, messages)?;
                computed::warn_array_float_equality(program, expr, context, messages);
                computed::warn_untyped_null(program, row, id, context, messages)?;
                computed::warn_rounding(program, expr, context, messages)?;
            }
            Visit::Enter => {}
        }
    }
    Ok(())
}

pub(super) fn projected_fields(
    program: &Program,
    root: u32,
    output: &CatalogSchema,
) -> Result<(u32, Option<Vec<Field>>), Error> {
    let prop = &program.properties.relations[root as usize];
    match &prop.fields {
        Properties::Scan { .. } | Properties::Filter { .. } => Ok((root, None)),
        Properties::Project { variables, .. }
            if variables.is_empty()
                && prop.metadata.only_alias_hints()
                && prop.metadata.traits.is_empty() =>
        {
            let [input] = program.producers.relations[root as usize].inputs.as_slice() else {
                return Err(Error("projection requires one input".into()));
            };
            let exprs = expressions(program, root)?;
            if exprs.len() != output.columns.len() {
                return Err(Error(
                    "projection width differs from the output schema".into(),
                ));
            }
            let fields = exprs
                .iter()
                .zip(&output.columns)
                .map(|(&expr, column)| Field::resolve(program, expr, column.ty))
                .collect::<Result<_, _>>()?;
            Ok((*input, Some(fields)))
        }
        _ => Err(Error(
            "query lowering requires a table scan or column projection".into(),
        )),
    }
}

/// Lower a projection whose input is a computed relation.
pub(super) fn has_relational_input(program: &Program, root: u32) -> bool {
    matches!(program.producers.relations[root as usize].inputs.as_slice(), &[input]
        if matches!(program.properties.relations[input as usize].fields,
            Properties::Values { .. } | Properties::Aggregate { .. } | Properties::Join { .. } | Properties::Project { .. } | Properties::Window { .. } | Properties::Uncollect { .. } | Properties::Set { .. }) || super::filter::over_relation(program, input))
}

pub(super) fn over_input(
    checkpoint: &mut Value,
    program: &Program,
    ids: &mut Ids,
    output: &CatalogSchema,
    root: u32,
    lower_input: impl FnOnce(
        &mut Value,
        &mut Ids,
        &CatalogSchema,
        u32,
    ) -> Result<std::rc::Rc<super::view::Stream>, Error>,
) -> Result<super::view::Stream, Error> {
    let (input, fields) = projected_fields(program, root, output)?;
    let fields = fields.ok_or_else(|| Error("missing projection fields".into()))?;
    let input_schema = input_schema(program, input, output)?;
    let stream = lower_input(checkpoint, ids, &input_schema, input)?;
    let projection = Projection {
        input: &input_schema,
        output,
        fields: &fields,
    };
    let id = ids.relation(root);
    let mut select = match (
        &stream.select,
        &program.properties.relations[input as usize].fields,
    ) {
        (None, Properties::Values { tuples }) if *tuples > 0 => Some(
            super::select_sql::SelectSql::scan(&stream.origin, &input_schema, false)?,
        ),
        (select, _) => select.clone(),
    };
    let origin = match &mut select {
        Some(select) => {
            select.project(&projection)?;
            projection.with_sql(&stream.origin, id, ids.plan(root)?, select.sql(output)?)?
        }
        None => projection.relation(&stream.origin, id, ids.plan(root)?)?,
    };
    let generated = checkpoint["next_generated_name"]
        .as_u64()
        .ok_or_else(|| Error("missing generated name counter".into()))?;
    let map = projection.map(program, ids, &stream.operator, origin.clone(), generated)?;
    let result = super::view::Stream {
        select,
        origin,
        operator: map["id"].clone(),
        output_type: reference(&map["outputType"])?,
        relation: json!({"ref":id}),
    };
    checkpoint["circuit"]["allOperators"]
        .as_array_mut()
        .expect("system operators")
        .push(map);
    checkpoint["next_generated_name"] = (generated + 1).into();
    Ok(result)
}

pub(super) fn input_schema(
    program: &Program,
    input: u32,
    output: &CatalogSchema,
) -> Result<CatalogSchema, Error> {
    use feldera_sql_rel_model::catalog::{Column, Name};
    let row = program.producers.relations[input as usize].row;
    let feldera_sql_rel_model::types::TypeKind::Row {
        fields: columns, ..
    } = &program.table.type_table.types[row.0 as usize].kind
    else {
        return Err(Error("expected a relational row type".into()));
    };
    // Intermediate rows use the view's source position for field layout.
    // The SQL text already belongs to the view and is never emitted for these rows.
    let diagnostic = feldera_sql_rel_model::operators::DiagnosticSource {
        origin: output.diagnostic.origin.clone(),
        text: String::new(),
        internal_text: String::new(),
        empty: output.diagnostic.empty,
    };
    Ok(CatalogSchema {
        source: output.source,
        name: output.name.clone(),
        properties: output.properties.clone(),
        values: output.values,
        columns: columns
            .iter()
            .enumerate()
            .map(|(i, field)| Column {
                name: Name {
                    name: field.name.name.clone(),
                    quoted: field.name.name != field.name.name.to_lowercase(),
                },
                index: i as u32,
                ty: field.ty,
                diagnostic: diagnostic.clone(),
                primary_key: false,
                unused: false,
                lateness: None,
                default_value: None,
                default_position: None,
            })
            .collect(),
        diagnostic,
    })
}

/// Calcite compresses the leading identity fields in its relational digest.
fn digest(columns: &[Field], input: &str, scan: usize) -> String {
    let prefix = columns
        .iter()
        .enumerate()
        .take_while(|(i, col)| matches!(col, Field::Column(index) if i == index))
        .count();
    let mut terms = vec![format!("input={input}#{scan}")];
    match prefix {
        0 => (),
        1 => terms.push("inputs=0".into()),
        n => terms.push(format!("inputs=0..{}", n - 1)),
    }
    if prefix < columns.len() {
        let fields = columns[prefix..]
            .iter()
            .map(Field::digest)
            .collect::<Vec<_>>()
            .join(", ");
        terms.push(format!("exprs=[{fields}]"));
    }
    format!("LogicalProject.({})", terms.join(","))
}

pub(super) struct Projection<'a> {
    pub input: &'a CatalogSchema,
    pub output: &'a CatalogSchema,
    pub fields: &'a [Field],
}

impl Projection<'_> {
    pub(super) fn relation(&self, scan: &Value, id: usize, plan: u64) -> Result<Value, Error> {
        let from = scan["sql"]
            .as_str()
            .and_then(|sql| sql.strip_prefix("SELECT *\n"))
            .ok_or_else(|| Error("missing SQL for scan".into()))?;
        let select = self
            .fields
            .iter()
            .zip(&self.output.columns)
            .map(|(field, output)| field.sql(self.input, &output.name.name))
            .collect::<Result<Vec<_>, _>>()?;
        self.with_sql(
            scan,
            id,
            plan,
            format!("SELECT {}\n{from}", select.join(", ")),
        )
    }

    pub(super) fn with_sql(
        &self,
        scan: &Value,
        id: usize,
        plan: u64,
        sql: String,
    ) -> Result<Value, Error> {
        let scan_id = scan["relId"]
            .as_u64()
            .ok_or_else(|| Error("missing physical input ID".into()))?
            as usize;
        let text = self
            .fields
            .iter()
            .zip(&self.output.columns)
            .map(|(field, output)| format!("{}=[{}]", output.name.name, field.digest()))
            .collect::<Vec<_>>();
        let child = scan["text"]
            .as_str()
            .ok_or_else(|| Error("missing relational text for scan".into()))?;
        let child_name = child
            .split_once('(')
            .map(|(name, _)| name)
            .ok_or_else(|| Error("missing input relation name".into()))?;
        let child = child.replace('\n', "\n  ");
        Ok(
            json!({"id":id,"relId":id,"planId":plan,"tableScan":false,"digest":digest(self.fields, child_name, scan_id),
            "text":format!("LogicalProject({})\n  {child}",text.join(", ")),
            "sql":sql,"statefulSqlName":null,"origin":scan["origin"]}),
        )
    }

    pub(super) fn map(
        &self,
        program: &Program,
        ids: &mut Ids,
        source: &Value,
        relation: Value,
        name: u64,
    ) -> Result<Value, Error> {
        let position =
            json!({"start_line_number":0,"start_column":0,"end_line_number":0,"end_column":0});
        let types = &program.table.type_table;
        let output_layout = RowLayout::new(self.output, types)?;
        let output = output_layout.tuple(ids, &position, true);
        let output_ref = reference(&output)?;
        let input = RowLayout::new(self.input, types)?;
        let mut parameter = super::closure::RowParameter::new(ids, &input, name)?;
        let mut values = Vec::with_capacity(self.fields.len());
        for (index, field) in self.fields.iter().enumerate() {
            let mut value = field.lower(ids, &mut parameter, &output_layout, index, &position)?;
            // Lowering can return a required operand for a nullable Rex call
            // (e.g. ROUND(integer, NULL)). The tuple still owns its declared type.
            if output_layout.column_layout(index).nullable() && value["type"]["mayBeNull"] == false
            {
                let mut cast = match value.get("position") {
                    Some(pos) => ids.node("DBSPCastExpression", pos),
                    None => ids.generated("DBSPCastExpression"),
                };
                cast["type"] = reference(&output["tupFields"][index])?;
                cast["safe"] = "SqlUnsafe".into();
                cast["source"] = value;
                value = cast;
            }
            values.push(value);
        }
        let mut body = ids.node("DBSPTupleExpression", &position);
        body["type"] = output_ref.clone();
        body["fields"] = values.into();
        let closure = parameter.close(ids, output_ref, body, Some(&position))?;
        let mut map = json!({"class":"DBSPMapOperator","id":ids.next_operator(),"annotations":[],
            "provenance":{"id":ids.next_origin(),"kind":"LastRel","position":position,"positions":[],"relation":relation},
            "inputs":[{"outputNumber":0,"operator":{"node":source}}]});
        map["outputType"] = stream_type(ids, output, &position)?;
        map["function"] = closure;
        Ok(map)
    }
}
