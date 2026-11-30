//! Move a conditional column argument of MIN or MAX into the aggregate filter.
use super::{BoundAggregate, Input, OptionalField, Program, ProjectValue, TableOperand};
use crate::program::table::{constants::as_output, filter, searched_case};

impl BoundAggregate {
    pub(super) fn filter_conditional_extrema(&mut self, program: &mut Program, names: &[String]) {
        let types = &mut program.table.type_table;
        for call in &mut self.calls {
            if !matches!(
                call.key,
                "SqlStdOperatorTable.MIN" | "SqlStdOperatorTable.MAX"
            ) {
                continue;
            }
            let [argument] = call.arguments.as_slice() else {
                continue;
            };
            let ProjectValue::Call {
                key: "SqlStdOperatorTable.CASE",
                arguments,
                ..
            } = &self.inputs[*argument as usize].value
            else {
                continue;
            };
            // Moving a computed value outside CASE can evaluate it on a rejected
            // row. A column read has no such effect.
            let (condition, column, positive) = match arguments.as_slice() {
                [test, TableOperand::Column(column), TableOperand::Null(_)] => {
                    (test, *column, true)
                }
                [test, TableOperand::Null(_), TableOperand::Column(column)] => {
                    (test, *column, false)
                }
                _ => continue,
            };
            let mut predicate =
                searched_case::truth_test(types, as_output(condition, condition.ty()), positive);
            if let OptionalField::Present { field } = call.filter {
                predicate = filter::conjunction::compose(
                    types,
                    vec![self.inputs[field as usize].value.clone(), predicate],
                );
            }
            // Calcite appends both fields before trimming the old CASE. The
            // profiler exposes their original names even after columns move.
            let first = self.inputs.len() as u32;
            call.arguments[0] = first;
            call.filter = OptionalField::Present { field: first + 1 };
            self.inputs.push(Input {
                name: names[column.field as usize].clone(),
                value: ProjectValue::Column(column),
                sql: None,
            });
            let name = match &predicate {
                ProjectValue::Column(c) => names[c.field as usize].clone(),
                _ => format!("$f{}", first + 1),
            };
            self.inputs.push(Input {
                name,
                value: predicate,
                sql: None,
            });
        }
    }
}
