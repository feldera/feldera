use super::{
    array::ArrayConstructor, array_slice::ArraySlice, array_transform::ArrayCall,
    computed::Computed, interval_count::cast, literal::ProjectedLiteral, split::SplitCall,
};
use crate::{
    closure::ExpressionInputs,
    source_table::{Ids, RowLayout},
    view::reference,
    Error,
};
use feldera_sql_rel_model::{
    catalog::CatalogSchema,
    expression_objects::{ObjectKind, ObjectPosition},
    expressions::ExprId,
    operators::OperatorObject,
    program::Program,
    types::TypeKind,
    TypeId,
};
use serde_json::Value;

pub(crate) enum Field {
    Column(usize),
    Computed(Box<Computed>),
    Array(Box<ArrayConstructor>),
    Split(Box<SplitCall>),
    ArraySlice(Box<ArraySlice>),
    ArrayTransform(Box<ArrayCall>),
    Literal(Box<ProjectedLiteral>),
    NullableLiteral(Box<ProjectedLiteral>),
}

pub(crate) fn quote(name: &str) -> String {
    format!("`{}`", name.replace('`', "``"))
}

pub(super) fn column_name(schema: &CatalogSchema, index: usize) -> Result<&str, Error> {
    schema
        .columns
        .get(index)
        .map(|column| column.name.name.as_str())
        .ok_or_else(|| Error(format!("projection field {index} outside input schema")))
}

impl Field {
    pub(super) fn resolve(program: &Program, id: ExprId, output: TypeId) -> Result<Self, Error> {
        let expr = &program.expressions.expressions[id.0 as usize];
        let types = &program.table.type_table.types;
        if expr.ty != output && types[expr.ty.0 as usize] != types[output.0 as usize] {
            return Err(Error(
                "projection type differs from the output column".into(),
            ));
        }
        let ty = &program.table.type_table.types[output.0 as usize];
        if let Some(literal) = ProjectedLiteral::wrapped(program, id)? {
            return Ok(Self::Literal(Box::new(literal)));
        }
        match &expr.kind {
            ObjectKind::InputRef { object } => Ok(Self::Column(
                program.table.objects[object.0 as usize].field as usize,
            )),
            ObjectKind::Literal { .. } => ProjectedLiteral::resolve(program, id)
                .map(Box::new)
                .map(Self::Literal),
            ObjectKind::Call {
                operator,
                arguments,
            } if matches!(ty.kind, TypeKind::Array { .. }) => {
                let graph = &program.expressions;
                let object = graph.operators[operator.0 as usize].object;
                if graph.operator_objects[object.0 as usize] == OperatorObject::array_slice() {
                    return ArraySlice::resolve(program, expr, arguments)
                        .map(Box::new)
                        .map(Self::ArraySlice);
                }
                if graph.operator_objects[object.0 as usize] == OperatorObject::split() {
                    return SplitCall::resolve(program, expr, arguments)
                        .map(Box::new)
                        .map(Self::Split);
                }
                if let Some(call) = ArrayCall::resolve(program, expr)? {
                    return Ok(Self::ArrayTransform(Box::new(call)));
                }
                if graph.operator_objects[object.0 as usize] == OperatorObject::array_constructor()
                {
                    return ArrayConstructor::resolve(program, id)
                        .map(Box::new)
                        .map(Self::Array);
                }
                Computed::resolve(program, id)
                    .map(Box::new)
                    .map(Self::Computed)
            }
            ObjectKind::Call {
                operator,
                arguments,
            } if ty.nullable
                && matches!(expr.position, ObjectPosition::Absent {})
                && matches!(&program.expressions.operator_objects[program.expressions.operators[operator.0 as usize].object.0 as usize],
                    OperatorObject::Builtin { registry, registry_version, key }
                    if registry == "calcite-s1-fixture" && registry_version == "1" && key == "SqlStdOperatorTable.CAST") =>
            {
                let [input] = arguments.as_slice() else {
                    return Err(Error("expected one projection CAST operand".into()));
                };
                if !matches!(
                    program.expressions.expressions[input.0 as usize].kind,
                    ObjectKind::Literal { .. }
                ) {
                    return Computed::resolve(program, id)
                        .map(Box::new)
                        .map(Self::Computed);
                }
                let value = ProjectedLiteral::resolve(program, *input)?;
                if value.ty.kind == ty.kind
                    && !value.ty.nullable
                    && matches!(
                        ty.kind,
                        TypeKind::Boolean {}
                            | TypeKind::Date {}
                            | TypeKind::Time { .. }
                            | TypeKind::Timestamp { .. }
                            | TypeKind::Uuid {}
                            | TypeKind::Float { .. }
                            | TypeKind::Decimal { .. }
                            | TypeKind::Character { .. }
                            | TypeKind::Binary { .. }
                            | TypeKind::Integer { signed: true, .. }
                    )
                {
                    return Ok(Self::NullableLiteral(Box::new(value)));
                }
                Err(Error("unsupported projection cast".into()))
            }
            ObjectKind::Call { .. } => Computed::resolve(program, id)
                .map(Box::new)
                .map(Self::Computed),
            _ => Err(Error("unsupported projection expression".into())),
        }
    }

    pub(super) fn digest(&self) -> String {
        match self {
            Self::Column(i) => format!("${i}"),
            Self::Computed(call) => call.digest(),
            Self::ArrayTransform(call) => call.digest(),
            Self::Array(array) => array.digest.clone(),
            Self::Split(call) => call.digest(),
            Self::ArraySlice(call) => call.digest(),
            Self::Literal(value) => value.digest.clone(),
            Self::NullableLiteral(value) => value.cast_digest(),
        }
    }

    pub(crate) fn expression_sql(&self, schema: &CatalogSchema) -> Result<String, Error> {
        Ok(match self {
            Self::Column(i) => quote(column_name(schema, *i)?),
            Self::Computed(call) => call.sql(&|index, _| column_name(schema, index).map(quote))?,
            Self::ArrayTransform(call) => call.sql(|i| column_name(schema, i).map(quote))?,
            Self::Array(array) => array.sql(&|i, _| column_name(schema, i).map(quote))?,
            Self::ArraySlice(call) => call.sql(|i| column_name(schema, i).map(quote))?,
            Self::Split(call) => call.sql(|i| column_name(schema, i).map(quote))?,
            Self::Literal(value) => value.sql(),
            Self::NullableLiteral(value) => value.cast_sql(),
        })
    }

    pub(super) fn sql(&self, schema: &CatalogSchema, alias: &str) -> Result<String, Error> {
        Ok(aliased(self.expression_sql(schema)?, alias))
    }

    pub(super) fn lower(
        &self,
        ids: &mut Ids,
        parameter: &mut dyn ExpressionInputs,
        output: &RowLayout<'_>,
        index: usize,
        position: &Value,
    ) -> Result<Value, Error> {
        let expression = match self {
            Self::Computed(call) => call.lower(ids, parameter),
            Self::ArrayTransform(call) => call.lower(ids, parameter),
            Self::Array(array) => array.lower(ids, parameter),
            Self::Split(call) => call.lower(ids, parameter),
            Self::ArraySlice(call) => call.lower(ids, parameter),
            Self::Literal(value) => value.lower(ids),
            Self::NullableLiteral(value) => {
                let literal = value.lower(ids)?;
                let target = output.column_type(ids, index);
                Ok(cast(ids, position, literal, target))
            }
            Self::Column(i) => parameter.read_owned(ids, *i),
        }?;
        // The projected tuple owns values produced by casts and array reads.
        if (matches!(
            expression["class"].as_str(),
            Some("DBSPCastExpression" | "DBSPBlockExpression")
        ) || expression["opcode"] == "SQL_INDEX")
            && output.column_layout(index).needs_clone()
        {
            let mut clone = match expression.get("position") {
                Some(position) => ids.node("DBSPCloneExpression", position),
                None => ids.generated("DBSPCloneExpression"),
            };
            clone["type"] = reference(&expression["type"])?;
            clone["expression"] = expression;
            Ok(clone)
        } else {
            Ok(expression)
        }
    }
}

pub(crate) fn aliased(expression: String, alias: &str) -> String {
    let quoted = quote(alias);
    if expression == quoted
        || alias
            .get(..5)
            .is_some_and(|prefix| prefix.eq_ignore_ascii_case("EXPR$"))
    {
        expression
    } else {
        format!("{expression} AS {quoted}")
    }
}
