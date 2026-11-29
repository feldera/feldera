//! Lower ELEMENT, ARRAY_MIN, and ARRAY_MAX to their sqllib overloads.
use super::Computed;
use crate::{closure::RowParameter, projection::array::ArrayArgument, source_table::Ids, Error};
use feldera_sql_rel_model::{
    expressions::ExprId,
    operators::{nullable_array_element, ArrayReduction},
    program::Program,
    types::{SqlType, TypeKind},
};
use serde_json::Value;

pub(super) struct Reduction {
    operation: ArrayReduction,
    array: ArrayArgument,
    function: String,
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
        if nullable_array_element(types, ty).as_ref() != Some(result) {
            return Err(Error("invalid scalar array function signature".into()));
        }
        let input = &types.types[ty.0 as usize];
        let TypeKind::Array { element, .. } = input.kind else {
            unreachable!()
        };
        let suffix = |nullable| if nullable { 'N' } else { '_' };
        Ok(Self {
            operation,
            array: ArrayArgument::resolve_child(program, array, budget, depth)?,
            function: format!(
                "{}{}{}",
                operation.name().to_ascii_lowercase(),
                suffix(input.nullable),
                suffix(types.types[element.0 as usize].nullable)
            ),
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
        row: &mut RowParameter,
    ) -> Result<Value, Error> {
        if computed.result.is_null_type() {
            let mut value = ids.generated("DBSPNullLiteral");
            value["type"] = computed.result.node(ids);
            return Ok(value);
        }
        let array = self.array.lower(ids, row, true)?;
        Ok(computed.apply(ids, &self.function, vec![array]))
    }
}
