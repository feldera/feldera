//! MIN and MAX share a nullable accumulator. An unfiltered extremum also
//! exposes its comparison closure so later passes can select a specialized operator.

use super::{
    operators::{edge, located},
    Call,
};
use crate::Error;
use feldera_sql_ir::{
    CircuitEditor, ExpressionId, ExpressionKind as Expr, Field, InnerKind, NodeId, TypeId, TypeKind,
};

impl Call {
    pub(super) fn extremum(
        &self,
        index: u32,
        minimum: bool,
        edit: &mut CircuitEditor,
        row: ExpressionId,
        result: TypeId,
        next: &mut u64,
    ) -> Result<(NodeId, ExpressionId), Error> {
        let (operation, opcode, semigroup) = if minimum {
            ("Min", "AGG_MIN", "MinSemigroup")
        } else {
            ("Max", "AGG_MAX", "MaxSemigroup")
        };
        let ty = edit.with_nullability(result, true)?;
        let zero = edit.typed_null(ty)?;
        let input = edit.dereference(row)?;
        let value = edit.tuple_field(input, index as usize)?;
        let value = edit.clone_if_needed(value)?;
        let value = edit.expand_tuple(row.into(), value)?;
        let acc = edit.variable(ty, next)?;
        let left = edit.clone_if_needed(acc)?;
        let right = edit.clone_if_needed(value)?;
        let mut operands = vec![
            ("left", edge(left)),
            ("right", edge(right)),
            ("opcode", Field::Data(opcode.into())),
        ];
        if let Some(index) = self.filter {
            let input = edit.dereference(row)?;
            let filter = edit.tuple_field(input, index as usize)?;
            operands.push(("condition", edge(filter)));
        }
        let increment = edit.make_expr(row.into(), Expr::ConditionalIncrement, ty, operands)?;
        let increment = located(edit, increment, &self.position)?;
        let weight_ty = edit.standard_type(row.into(), TypeKind::Weight)?;
        // S1 lowering starts with the compiler-owned t_0 weight variable.
        let weight = edit.named_variable(weight_ty, "t_0")?;
        let closure = edit.closure_from_variables(increment, &[acc, row, weight])?;
        let closure = located(edit, closure, &self.position)?;
        let semigroup = edit.inner_at(
            increment.into(),
            InnerKind::Type(TypeKind::User),
            [
                ("typeArgs", Field::Array(vec![edge(ty)])),
                ("name", Field::Data(semigroup.into())),
                ("code", Field::Data("SEMIGROUP".into())),
                ("mayBeNull", Field::Data(false.into())),
            ],
        )?;
        let mut fields = vec![
            ("semigroup", edge(semigroup)),
            ("zero", edge(zero)),
            ("increment", edge(closure)),
            ("emptySetResult", edge(zero)),
            ("type", edge(edit.expression_type(zero)?)),
        ];
        let kind = if self.filter.is_some() {
            Expr::NonLinearAggregate
        } else {
            let compared = edit.closure_from_variables(value, &[row])?;
            fields.push(("comparedValue", edge(compared)));
            fields.push(("operation", Field::Data(operation.into())));
            Expr::MinMaxAggregate
        };
        Ok((
            edit.inner_at(increment.into(), InnerKind::Expression(kind), fields)?,
            zero,
        ))
    }
}
