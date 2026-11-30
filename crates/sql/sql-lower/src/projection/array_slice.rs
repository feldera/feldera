//! Lower Feldera's three-argument ARRAY_SLICE with the runtime's signed 32-bit offsets.
use super::{array::ArrayArgument, computed::function_path, interval_count::cast};
use crate::{
    Error,
    closure::ExpressionInputs,
    source_table::{ColumnLayout, Ids, expression_range},
};
use feldera_sql_rel_model::{
    expression_objects::ExpressionObject, expressions::ExprId, operators::array_slice_result,
    program::Program,
};
use serde_json::Value;

pub(crate) struct ArraySlice {
    array: ArrayArgument,
    indices: [(ArrayArgument, Option<ColumnLayout>); 2],
    function: String,
    result: ColumnLayout,
    position: Value,
}

impl ArraySlice {
    pub(super) fn resolve(
        program: &Program,
        expr: &ExpressionObject,
        args: &[ExprId],
        budget: &mut usize,
        depth: usize,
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
        let array = ArrayArgument::resolve_child(program, array, budget, depth)?;
        let mut index = |id| {
            let input = &types.types[source_type(id).0 as usize];
            let target = crate::integer::runtime_i32_cast(input)?;
            Ok::<_, Error>((
                ArrayArgument::resolve_child(program, id, budget, depth)?,
                target,
            ))
        };
        let result = types
            .column_type(expr.ty)
            .ok_or_else(|| Error("unsupported ARRAY_SLICE result".into()))?;
        Ok(Self {
            array,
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

    pub(super) fn lower(
        &self,
        ids: &mut Ids,
        row: &mut dyn ExpressionInputs,
    ) -> Result<Value, Error> {
        let mut args = vec![self.array.lower(ids, row, true)?];
        for (arg, target) in &self.indices {
            let value = arg.lower(ids, row, false)?;
            args.push(if let Some(target) = target {
                let ty =
                    target.type_node_with_origin(ids, !matches!(arg, ArrayArgument::Column(_)));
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
