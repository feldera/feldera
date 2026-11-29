use super::{
    array::ArrayConstructor, array_slice::ArraySlice, array_transform::ArrayCall,
    computed::Computed, interval_count::cast, literal::ProjectedLiteral, split::SplitCall,
};
use crate::{
    closure::RowParameter,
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
        if expr.ty != output {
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
                ArrayConstructor::resolve(program, id)
                    .map(Box::new)
                    .map(Self::Array)
            }
            ObjectKind::Call {
                operator,
                arguments,
            } if ty.nullable && matches!(expr.position, ObjectPosition::Absent {}) => {
                let resolved = &program.expressions.operators[operator.0 as usize];
                let builtin = &program.expressions.operator_objects[resolved.object.0 as usize];
                let [input] = arguments.as_slice() else {
                    return Err(Error("unsupported projection call".into()));
                };
                if !matches!(builtin, OperatorObject::Builtin { registry, registry_version, key }
                    if registry == "calcite-s1-fixture" && registry_version == "1" && key == "SqlStdOperatorTable.CAST")
                {
                    return Err(Error("unsupported projection call".into()));
                }
                if matches!(ty.kind, TypeKind::Decimal { .. })
                    && !matches!(
                        program.expressions.expressions[input.0 as usize].kind,
                        ObjectKind::Literal { .. }
                    )
                {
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
            Self::Array(array) => array.sql.clone(),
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
        parameter: &mut RowParameter,
        ty: &TypeKind,
        output: &RowLayout<'_>,
        index: usize,
        position: &Value,
    ) -> Result<Value, Error> {
        match self {
            Self::Computed(call) => call.lower(ids, parameter),
            Self::ArrayTransform(call) => call.lower(ids, parameter),
            Self::Array(array) => array.lower(ids),
            Self::Split(call) => call.lower(ids, parameter),
            Self::ArraySlice(call) => call.lower(ids, parameter),
            Self::Literal(value) => value.lower(ids),
            Self::NullableLiteral(value) => {
                let literal = value.lower(ids)?;
                let target = output.column_type(ids, index);
                let expression = cast(ids, position, literal, target);
                if matches!(ty, TypeKind::Character { .. } | TypeKind::Binary { .. }) {
                    let mut clone = ids.node("DBSPCloneExpression", position);
                    clone["type"] = reference(&expression["type"])?;
                    clone["expression"] = expression;
                    Ok(clone)
                } else {
                    Ok(expression)
                }
            }
            Self::Column(i) => {
                if matches!(
                    ty,
                    TypeKind::Character { .. }
                        | TypeKind::Binary { .. }
                        | TypeKind::Array { .. }
                        | TypeKind::Map { .. }
                        | TypeKind::Row { .. }
                        | TypeKind::Uuid {}
                        | TypeKind::Variant {}
                ) {
                    parameter.read_cloned(ids, *i)
                } else {
                    parameter.read(ids, *i)
                }
            }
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
