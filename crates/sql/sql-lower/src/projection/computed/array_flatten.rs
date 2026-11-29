//! ARRAY_FLATTEN removes one array dimension. A NULL inner array makes the result NULL.
use super::Computed;
use crate::{
    closure::ExpressionInputs,
    projection::array::ArrayArgument,
    source_table::{expression_range, Ids},
    Error,
};
use feldera_sql_rel_model::{
    expressions::ExprId,
    operators::RuntimeFunction,
    program::Program,
    types::{SqlType, TypeKind},
};
use serde_json::{json, Value};

pub(super) struct Flatten {
    array: ArrayArgument,
    overload: Option<String>,
}

impl Flatten {
    pub(super) fn resolve(
        program: &Program,
        arg: ExprId,
        result: &SqlType,
        budget: &mut usize,
        depth: usize,
    ) -> Result<Self, Error> {
        let types = &program.table.type_table;
        let ty = program.expressions.expressions[arg.0 as usize].ty;
        if !RuntimeFunction::ArrayFlatten
            .result(types, [ty])
            .is_some_and(|expected| expected.matches(types, result))
        {
            return Err(Error("invalid ARRAY_FLATTEN signature".into()));
        }
        let outer = &types.types[ty.0 as usize];
        let overload = if let TypeKind::Array { element, .. } = outer.kind {
            let suffix = |nullable| if nullable { 'N' } else { '_' };
            Some(format!(
                "array_flatten{}{}",
                suffix(outer.nullable),
                suffix(types.types[element.0 as usize].nullable)
            ))
        } else {
            None
        };
        Ok(Self {
            array: ArrayArgument::resolve_child(program, arg, budget, depth)?,
            overload,
        })
    }
    pub(super) fn digest(&self) -> String {
        format!("array_flatten({})", self.array.digest())
    }
    pub(super) fn sql(
        &self,
        column: &impl Fn(usize, u8) -> Result<String, Error>,
    ) -> Result<String, Error> {
        Ok(format!(
            "ARRAY_FLATTEN({})",
            self.array.sql(&|i| column(i, 0))?
        ))
    }
    pub(super) fn lower(
        &self,
        ids: &mut Ids,
        call: &Computed,
        row: &mut dyn ExpressionInputs,
    ) -> Result<Value, Error> {
        if let Some(name) = &self.overload {
            let arg = self.array.lower(ids, row, true)?;
            Ok(call.apply(ids, name, vec![arg]))
        } else {
            let mut null = ids.generated("DBSPArrayExpression");
            null["type"] = call.result.node(ids);
            Ok(null)
        }
    }
}

pub(in crate::projection) fn warn_untyped_null(
    program: &Program,
    row: feldera_sql_rel_model::TypeId,
    id: ExprId,
    context: &Value,
    messages: &mut Vec<Value>,
) -> Result<(), Error> {
    let graph = &program.expressions;
    let Some((op, &[arg])) = graph.scalar_call(id) else {
        return Ok(());
    };
    let ty = graph.expressions[arg.0 as usize].ty;
    if RuntimeFunction::ArrayFlatten.matches(op)
        && matches!(
            program.table.type_table.types[ty.0 as usize].kind,
            TypeKind::Null {}
        )
    {
        let range = expression_range(&graph.expressions[id.0 as usize].position);
        let array = ArrayArgument::resolve(program, arg)?;
        let text = array.sql(&|i| crate::projection::diagnostic_column(program, row, i))?;
        messages.push(json!({"type":"unnecessary function call","message":format!("ARRAY_FLATTEN({text}){}: always returns NULL", crate::projection::line_suffix(&range)), "warning":true,"continuation":false,"context":context,"range":range}));
    }
    Ok(())
}
