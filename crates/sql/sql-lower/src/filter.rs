//! Lower a bound table predicate into its relational provenance and DBSP closure.

mod boolean;

use super::{
    Error,
    closure::RowParameter,
    projection::{Computed, quote},
    select_sql::SelectSql,
    source_table::{Ids, RowLayout, range},
    view::Stream,
    view::reference,
};
use crate::closure::ExpressionInputs;
use boolean::BooleanField;
use feldera_sql_rel_model::{
    catalog::CatalogSchema,
    expression_objects::{ObjectKind, ObjectPosition},
    expressions::ExprId,
    operators::OperatorObject,
    program::Program,
    relation_properties::Properties,
    types::TypeKind,
};
use serde_json::{Value, json};

pub(super) fn over_relation(program: &Program, id: u32) -> bool {
    matches!(
        program.properties.relations[id as usize].fields,
        Properties::Filter { .. }
    ) && matches!(program.producers.relations[id as usize].inputs.as_slice(), &[child]
            if matches!(program.properties.relations[child as usize].fields, Properties::Join { .. } | Properties::Project { .. } | Properties::Values { .. } | Properties::Aggregate { .. } | Properties::Window { .. } | Properties::Uncollect { .. } | Properties::Set { .. }))
}

fn field_name(schema: &CatalogSchema, index: usize) -> Result<String, Error> {
    let field = schema
        .columns
        .get(index)
        .ok_or_else(|| Error(format!("filter field {index} outside input schema")))?;
    Ok(quote(&field.name.name))
}

pub(super) fn lower_over_input(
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
    ) -> Result<std::rc::Rc<Stream>, Error>,
) -> Result<Stream, Error> {
    let (child, predicate) = Predicate::resolve(program, root)?;
    let input = super::projection::input_schema(program, child, output)?;
    let stream = lower_input(checkpoint, ids, &input, child)?;
    predicate
        .expect("resolved filter")
        .over_relation(checkpoint, program, ids, &input, root, &stream)
}

pub(super) struct Predicate {
    condition: Condition,
    position: Value,
}

enum Condition {
    Constant(bool),
    Field(BooleanField),
    Scalar {
        expression: Box<Computed>,
        nullable: bool,
    },
}

impl Predicate {
    pub(super) fn resolve(program: &Program, id: u32) -> Result<(u32, Option<Self>), Error> {
        let relation = &program.properties.relations[id as usize];
        if let Properties::Scan { .. } = relation.fields {
            return Ok((id, None));
        }
        let Properties::Filter { variables } = &relation.fields else {
            return Err(Error(
                "expected a scan below the filter or projection".into(),
            ));
        };
        let [input] = program.producers.relations[id as usize].inputs.as_slice() else {
            return Err(Error("filter requires one input".into()));
        };
        if !variables.is_empty()
            || !relation.metadata.traits.is_empty()
            || !relation.metadata.hints.is_empty()
        {
            return Err(Error("unsupported filter metadata".into()));
        }
        let [root] = super::projection::expressions(program, id)? else {
            return Err(Error("filter requires one predicate".into()));
        };
        Ok((*input, Some(Self::from_expression(program, *root)?)))
    }

    fn from_expression(program: &Program, root: ExprId) -> Result<Self, Error> {
        let type_of = |id: ExprId| {
            &program.table.type_table.types
                [program.expressions.expressions[id.0 as usize].ty.0 as usize]
        };
        if !matches!(type_of(root).kind, TypeKind::Boolean {}) {
            return Err(Error("filter requires a BOOLEAN predicate".into()));
        }
        let expr = &program.expressions.expressions[root.0 as usize];
        let position = match &expr.position {
            ObjectPosition::Present { position, .. } => range(
                position.line,
                position.column,
                position.end_line,
                position.end_column,
            ),
            ObjectPosition::Absent {} => range(0, 0, 0, 0),
        };
        if let ObjectKind::Literal { literal } = &expr.kind {
            if let (feldera_sql_rel_model::literals::LiteralValue::Boolean { value }, false) =
                (&literal.value, type_of(root).nullable)
            {
                return Ok(Self {
                    position,
                    condition: Condition::Constant(*value),
                });
            }
            return Err(Error("expected a required Boolean filter literal".into()));
        }
        if matches!(expr.kind, ObjectKind::InputRef { .. }) {
            return Ok(Self {
                position,
                condition: Condition::Field(BooleanField::resolve(program, root, false)?),
            });
        }
        let ObjectKind::Call {
            operator,
            arguments,
        } = &expr.kind
        else {
            return Err(Error("expected a Boolean field or a predicate call".into()));
        };
        let resolved = &program.expressions.operators[operator.0 as usize];
        let OperatorObject::Builtin {
            registry,
            registry_version,
            key,
        } = &program.expressions.operator_objects[resolved.object.0 as usize]
        else {
            return Err(Error("expected a built-in filter predicate".into()));
        };
        if registry != "calcite-s1-fixture" || registry_version != "1" {
            return Err(Error("unsupported filter operator registry".into()));
        }
        if key == "SqlStdOperatorTable.IS_TRUE" {
            let [argument] = arguments.as_slice() else {
                return Err(Error("IS TRUE requires one operand".into()));
            };
            return Ok(Self {
                position,
                condition: Condition::Field(BooleanField::resolve(program, *argument, true)?),
            });
        }
        if !matches!(
            key.as_str(),
            "SqlStdOperatorTable.IS_NULL"
                | "SqlStdOperatorTable.IS_NOT_NULL"
                | "SqlStdOperatorTable.SEARCH"
                | "SqlStdOperatorTable.LIKE"
                | "SqlLibraryOperators.ILIKE"
                | "SqlStdOperatorTable.NOT"
                | "SqlStdOperatorTable.AND"
                | "SqlStdOperatorTable.OR"
        ) && super::integer::comparison(key).is_none()
        {
            return Err(Error("unsupported comparison operator".into()));
        }
        let expression = Box::new(Computed::resolve(program, root)?);
        Ok(Self {
            position,
            condition: Condition::Scalar {
                nullable: expression.output_nullable(),
                expression,
            },
        })
    }

    pub(super) fn relation(
        &self,
        input: &CatalogSchema,
        scan: &Value,
        id: usize,
        plan: u64,
    ) -> Result<Value, Error> {
        let (condition, predicate) = self.render(&|i, _| field_name(input, i))?;
        let sql = scan["sql"].as_str().expect("scan SQL");
        Self::origin(
            scan,
            id,
            plan,
            &condition,
            format!("{sql}\nWHERE {predicate}"),
        )
    }

    fn render(
        &self,
        column: &impl Fn(usize, u8) -> Result<String, Error>,
    ) -> Result<(String, String), Error> {
        match &self.condition {
            Condition::Scalar { expression, .. } => {
                Ok((expression.digest(), expression.sql(column)?))
            }
            Condition::Constant(value) => Ok((value.to_string(), value.to_string().to_uppercase())),
            Condition::Field(field) => field.render(column),
        }
    }

    fn origin(
        input: &Value,
        id: usize,
        plan: u64,
        condition: &str,
        sql: String,
    ) -> Result<Value, Error> {
        let child = input["text"]
            .as_str()
            .ok_or_else(|| Error("missing filter input description".into()))?;
        let (form, _) = child
            .split_once('(')
            .ok_or_else(|| Error("missing filter input form".into()))?;
        let child = child.replace('\n', "\n  ");
        Ok(json!({"id":id,"relId":id,"planId":plan,"tableScan":false,
            "digest":format!("LogicalFilter.(input={form}#{},condition={condition})",input["relId"]),
            "text":format!("LogicalFilter(condition=[{condition}])\n  {child}"),
            "sql":sql,"statefulSqlName":null,"origin":input["origin"]}))
    }

    pub(super) fn select_sql(
        &self,
        select: &mut SelectSql,
        schema: &CatalogSchema,
        form: feldera_sql_rel_model::input_producers::RelationForm,
    ) -> Result<(String, String), Error> {
        use feldera_sql_rel_model::input_producers::RelationForm;
        if form == RelationForm::LogicalProject {
            select.wrap(schema)?;
        }
        let (condition, predicate) =
            self.render(&|i, precedence| select.column_sql(i, precedence))?;
        Ok((
            condition,
            select.filter(schema, &predicate, form == RelationForm::LogicalJoin)?,
        ))
    }

    fn over_relation(
        &self,
        checkpoint: &mut Value,
        program: &Program,
        ids: &mut Ids,
        schema: &CatalogSchema,
        root: u32,
        stream: &Stream,
    ) -> Result<Stream, Error> {
        let input = program.producers.relations[root as usize].inputs[0];
        let fields = &program.properties.relations[input as usize].fields;
        let mut select = if matches!(fields, Properties::Values { .. }) {
            SelectSql::filtered_values(&stream.origin, schema)?
        } else {
            stream
                .select
                .clone()
                .ok_or_else(|| Error("missing SELECT for filter input".into()))?
        };
        let (condition, sql) = self.select_sql(
            &mut select,
            schema,
            program.producers.relations[input as usize].form,
        )?;
        let id = ids.relation(root);
        let origin = Self::origin(&stream.origin, id, ids.plan(root)?, &condition, sql)?;
        let generated = checkpoint["next_generated_name"]
            .as_u64()
            .ok_or_else(|| Error("missing generated name counter".into()))?;
        let layout = RowLayout::new(schema, &program.table.type_table)?;
        let closure = self.closure(ids, &layout, generated)?;
        let op = Self::append_operator(
            checkpoint["circuit"]["allOperators"]
                .as_array_mut()
                .expect("system operators"),
            ids,
            &stream.operator,
            &stream.output_type,
            &origin,
            closure,
        );
        checkpoint["next_generated_name"] = (generated + 1).into();
        Ok(Stream {
            select: Some(select),
            operator: op.into(),
            output_type: stream.output_type.clone(),
            origin,
            relation: json!({"ref":id}),
        })
    }

    pub(super) fn append_operator(
        operators: &mut Vec<Value>,
        ids: &mut Ids,
        source: &Value,
        output: &Value,
        origin: &Value,
        closure: Value,
    ) -> u64 {
        let op = ids.next_operator();
        let unknown = range(0, 0, 0, 0);
        operators.push(json!({"class":"DBSPFilterOperator","id":op,"annotations":[],
            "provenance":{"id":ids.next_origin(),"kind":"LastRel","position":unknown,"positions":[],"relation":origin},
            "inputs":[{"outputNumber":0,"operator":{"node":source}}],"outputType":output,"function":closure}));
        op
    }

    pub(super) fn closure(
        &self,
        ids: &mut Ids,
        layout: &RowLayout<'_>,
        ordinal: u64,
    ) -> Result<Value, Error> {
        let mut parameter = RowParameter::new(ids, layout, ordinal)?;
        let (result, body) = match &self.condition {
            Condition::Constant(value) => {
                let mut body = crate::values::scalar::boolean_literal(ids, *value);
                let refer = reference(&body["type"])?;
                let ty = std::mem::replace(&mut body["type"], refer);
                (ty, body)
            }
            Condition::Field(field) => field.lower(ids, &mut parameter, &self.position)?,
            Condition::Scalar {
                expression,
                nullable,
            } => {
                let mut body = expression.lower(ids, &mut parameter)?;
                let result = if *nullable {
                    let mut boolean = match parameter.type_position(&body["type"]) {
                        Some(position) => ids.node("DBSPTypeBool", position),
                        None => ids.generated("DBSPTypeBool"),
                    };
                    boolean["code"] = "BOOL".into();
                    boolean["mayBeNull"] = false.into();
                    let mut wrap = match body.get("position") {
                        Some(position) => ids.node("DBSPUnaryExpression", position),
                        None => ids.generated("DBSPUnaryExpression"),
                    };
                    wrap["source"] = body;
                    wrap["type"] = reference(&boolean)?;
                    wrap["opcode"] = "WRAP_BOOL".into();
                    body = wrap;
                    boolean
                } else {
                    let refer = reference(&body["type"])?;
                    std::mem::replace(&mut body["type"], refer)
                };
                (result, body)
            }
        };
        parameter.close(ids, result, body, Some(&self.position))
    }
}
