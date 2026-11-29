//! SQL array reads borrow the collection and return a nullable element.
use super::{Computed, Operand};
use crate::{
    closure::ExpressionInputs, projection::array::ArrayArgument, source_table::Ids,
    view::reference, Error,
};
use feldera_sql_ir::BinaryOp;
use feldera_sql_rel_model::{
    expressions::ExprId,
    operators::array_item_result,
    program::Program,
    types::{SqlType, TypeKind},
};
use serde_json::Value;

pub(super) struct ArrayItem {
    array: ArrayArgument,
    index: Operand,
    nullable_element: bool,
}

impl ArrayItem {
    pub(super) fn resolve(
        program: &Program,
        array: ExprId,
        index: ExprId,
        result: &SqlType,
        budget: &mut usize,
        depth: usize,
    ) -> Result<Self, Error> {
        let ty = |id: ExprId| program.expressions.expressions[id.0 as usize].ty;
        let types = &program.table.type_table;
        if array_item_result(types, ty(array), ty(index)).as_ref() != Some(result) {
            return Err(Error("unsupported array subscript signature".into()));
        }
        let TypeKind::Array { element, .. } = types.types[ty(array).0 as usize].kind else {
            unreachable!()
        };
        Ok(Self {
            array: ArrayArgument::resolve_child(program, array, budget, depth)?,
            index: Operand::resolve(program, index, budget, depth)?,
            nullable_element: types.types[element.0 as usize].nullable,
        })
    }

    pub(super) fn digest(&self) -> String {
        format!("ITEM({}, {})", self.array.digest(), self.index.digest())
    }

    pub(super) fn sql(
        &self,
        column: &impl Fn(usize, u8) -> Result<String, Error>,
    ) -> Result<String, Error> {
        Ok(format!(
            "{}[{}]",
            self.array.sql(&|i| column(i, u8::MAX))?,
            self.index.sql(column, 0)?
        ))
    }

    pub(super) fn lower(
        &self,
        ids: &mut Ids,
        computed: &Computed,
        row: &mut dyn ExpressionInputs,
    ) -> Result<Value, Error> {
        let mut array = self.array.lower(ids, row, false)?;
        let ty = if let ArrayArgument::Column(i) = self.array {
            let element = row.array_element_type(i)?;
            if self.nullable_element {
                reference(element)?
            } else {
                computed.result.node(ids)
            }
        } else if self.nullable_element {
            // The result defines the type before the constructor refers to it.
            let element = &mut array["type"]["typeArgs"][0];
            let reference = reference(element)?;
            std::mem::replace(element, reference)
        } else {
            computed.result.node(ids)
        };
        let mut expr = ids.node("DBSPBinaryExpression", &computed.position);
        expr["type"] = ty;
        expr["left"] = array;
        expr["right"] = self.index.lower(ids, row)?;
        expr["opcode"] = BinaryOp::SqlIndex.wire_name().into();
        Ok(expr)
    }
}
