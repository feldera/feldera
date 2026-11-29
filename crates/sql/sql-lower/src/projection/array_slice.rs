//! Lower Feldera's three-argument ARRAY_SLICE with the runtime's signed 32-bit offsets.
use super::{
    array::{ArrayConstructor, EmptyArrayCast},
    computed::function_path,
    interval_count::cast,
    literal::ProjectedLiteral,
};
use crate::{
    closure::RowParameter,
    source_table::{expression_range, ColumnLayout, Ids},
    Error,
};
use feldera_sql_rel_model::{
    expression_objects::{ExpressionObject, ObjectKind},
    expressions::ExprId,
    operators::array_slice_result,
    program::Program,
    types::{IntegerWidth, TypeKind},
};
use serde_json::Value;

enum Argument {
    Column(usize),
    Literal(Box<ProjectedLiteral>),
    Constructor(Box<ArrayConstructor>),
    EmptyCast(Box<EmptyArrayCast>),
}

impl Argument {
    fn resolve(program: &Program, id: ExprId) -> Result<Self, Error> {
        Ok(match program.expressions.expressions[id.0 as usize].kind {
            ObjectKind::InputRef { object } => {
                Self::Column(program.table.objects[object.0 as usize].field as usize)
            }
            ObjectKind::Literal { .. } => {
                Self::Literal(Box::new(ProjectedLiteral::resolve(program, id)?))
            }
            ObjectKind::Call { .. } if let Some(cast) = EmptyArrayCast::resolve(program, id)? => {
                Self::EmptyCast(Box::new(cast))
            }
            _ => Self::Constructor(Box::new(ArrayConstructor::resolve(program, id)?)),
        })
    }

    fn digest(&self) -> String {
        match self {
            Self::Column(i) => format!("${i}"),
            Self::Literal(lit) => lit.digest.clone(),
            Self::Constructor(a) => a.digest.clone(),
            Self::EmptyCast(a) => a.digest.clone(),
        }
    }

    fn sql(&self, column: &impl Fn(usize) -> Result<String, Error>) -> Result<String, Error> {
        match self {
            Self::Column(i) => column(*i),
            Self::Literal(lit) => Ok(lit.value.sql.clone()),
            Self::Constructor(a) => Ok(a.sql.clone()),
            Self::EmptyCast(a) => Ok(a.sql.clone()),
        }
    }

    fn lower(&self, ids: &mut Ids, row: &mut RowParameter, owned: bool) -> Result<Value, Error> {
        match self {
            Self::Column(i) if owned => row.read_cloned(ids, *i),
            Self::Column(i) => row.read(ids, *i),
            Self::Literal(lit) => lit.lower(ids),
            Self::Constructor(a) => a.lower(ids),
            Self::EmptyCast(a) => Ok(a.lower(ids)),
        }
    }
}

pub(crate) struct ArraySlice {
    array: Argument,
    indices: [(Argument, Option<ColumnLayout>); 2],
    function: String,
    result: ColumnLayout,
    position: Value,
}

impl ArraySlice {
    pub(super) fn resolve(
        program: &Program,
        expr: &ExpressionObject,
        args: &[ExprId],
    ) -> Result<Self, Error> {
        let &[array, start, len] = args else {
            return Err(Error("expected three arguments to ARRAY_SLICE".into()));
        };
        let types = &program.table.type_table;
        let source_type = |id: ExprId| program.expressions.expressions[id.0 as usize].ty;
        let arguments = [array, start, len].map(source_type);
        let expected = array_slice_result(types, arguments)
            .ok_or_else(|| Error("invalid ARRAY_SLICE operand types".into()))?;
        if types.types[expr.ty.0 as usize] != expected {
            return Err(Error(
                "ARRAY_SLICE result differs from its inferred array type".into(),
            ));
        }
        let mut function = String::from("array_slice");
        for id in arguments {
            function.push(if types.types[id.0 as usize].nullable {
                'N'
            } else {
                '_'
            });
        }
        let index = |id| {
            let input = &types.types[source_type(id).0 as usize];
            let integer = TypeKind::Integer {
                width: IntegerWidth::I32,
                signed: true,
            };
            let target = if input.kind == integer {
                None
            } else {
                Some(ColumnLayout::scalar(
                    &feldera_sql_rel_model::types::SqlType {
                        kind: integer,
                        ..input.clone()
                    },
                )?)
            };
            Ok::<_, Error>((Argument::resolve(program, id)?, target))
        };
        let result = types
            .column_type(expr.ty)
            .ok_or_else(|| Error("unsupported ARRAY_SLICE result".into()))?;
        Ok(Self {
            array: Argument::resolve(program, array)?,
            indices: [index(start)?, index(len)?],
            function,
            result: ColumnLayout::lower(&result)?,
            position: expression_range(&expr.position),
        })
    }

    pub(super) fn digest(&self) -> String {
        format!(
            "array_slice({}, {}, {})",
            self.array.digest(),
            self.indices[0].0.digest(),
            self.indices[1].0.digest()
        )
    }

    pub(crate) fn sql(
        &self,
        column: impl Fn(usize) -> Result<String, Error>,
    ) -> Result<String, Error> {
        Ok(format!(
            "ARRAY_SLICE({}, {}, {})",
            self.array.sql(&column)?,
            self.indices[0].0.sql(&column)?,
            self.indices[1].0.sql(&column)?
        ))
    }

    pub(super) fn lower(&self, ids: &mut Ids, row: &mut RowParameter) -> Result<Value, Error> {
        let mut args = vec![self.array.lower(ids, row, true)?];
        for (arg, target) in &self.indices {
            let value = arg.lower(ids, row, false)?;
            args.push(if let Some(target) = target {
                let ty = target.type_node_with_origin(ids, !matches!(arg, Argument::Column(_)));
                cast(ids, &self.position, value, ty)
            } else {
                value
            });
        }
        let mut expr = ids.node("DBSPApplyExpression", &self.position);
        expr["type"] = self.result.node(ids);
        expr["function"] = function_path(ids, &self.function);
        expr["arguments"] = args.into();
        Ok(expr)
    }
}
