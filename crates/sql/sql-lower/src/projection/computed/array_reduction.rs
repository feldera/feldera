//! Lower ELEMENT, ARRAY_MIN, and ARRAY_MAX to their sqllib overloads.
use super::Computed;
use crate::{
    closure::ExpressionInputs, projection::array::ArrayArgument, source_table::Ids, Error,
};
use feldera_sql_rel_model::{
    expressions::ExprId,
    operators::ArrayReduction,
    program::Program,
    types::{SqlType, TypeKind},
};
use serde_json::Value;

pub(super) struct Reduction {
    operation: ArrayReduction,
    array: ArrayArgument,
    function: Option<String>,
}

impl Reduction {
    pub(super) fn resolve(
        program: &Program,
        operation: ArrayReduction,
        array: ExprId,
        result: &SqlType,
        budget: &mut usize,
        depth: usize,
    ) -> Result<Self, Error> {
        let ty = program.expressions.expressions[array.0 as usize].ty;
        let types = &program.table.type_table;
        if operation.result(types, ty).as_ref() != Some(result) {
            return Err(Error("invalid scalar array function signature".into()));
        }
        let input = &types.types[ty.0 as usize];
        let function = if matches!(result.kind, TypeKind::Null {}) {
            None
        } else if let TypeKind::Array { element, .. } = input.kind {
            let suffix = |nullable| if nullable { 'N' } else { '_' };
            Some(format!(
                "{}{}{}",
                operation.name().to_ascii_lowercase(),
                suffix(input.nullable),
                suffix(types.types[element.0 as usize].nullable)
            ))
        } else {
            return Err(Error("expected an ARRAY operand".into()));
        };
        Ok(Self {
            operation,
            array: ArrayArgument::resolve_child(program, array, budget, depth)?,
            function,
        })
    }

    pub(super) fn digest(&self) -> String {
        format!("{}({})", self.operation.name(), self.array.digest())
    }
    pub(super) fn sql(
        &self,
        column: &impl Fn(usize, u8) -> Result<String, Error>,
    ) -> Result<String, Error> {
        Ok(format!(
            "{}({})",
            self.operation.name(),
            self.array.sql(&|i| column(i, 0))?
        ))
    }
    pub(super) fn lower(
        &self,
        ids: &mut Ids,
        computed: &Computed,
        row: &mut dyn ExpressionInputs,
    ) -> Result<Value, Error> {
        let Some(function) = &self.function else {
            let mut value = ids.generated("DBSPNullLiteral");
            value["type"] = computed.result.node(ids);
            return Ok(value);
        };
        let array = self.array.lower(ids, row, true)?;
        Ok(computed.apply(ids, function, vec![array]))
    }
}
