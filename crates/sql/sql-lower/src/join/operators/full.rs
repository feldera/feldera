//! Add unmatched rows from each preserved input to the matched pairs.
//! Rows with a NULL key bypass the indexes used by the two antijoins.
use super::{index, port, Index, IndexMode, Input, KeyFilter};
use crate::{
    closure::{edge, located},
    Error,
};
use feldera_sql_ir::{
    CircuitEditor, ExpressionId, NodeId, OperatorKind, OutputPort, TypeId, TypeKind,
};
use feldera_sql_rel_model::relation_properties::JoinKind;
use serde_json::Value;

pub(super) struct Unmatched<'a> {
    pub(super) edit: &'a mut CircuitEditor,
    pub(super) result: TypeId,
    pub(super) position: &'a Value,
    pub(super) next: &'a mut u64,
    pub(super) operators: &'a mut Vec<NodeId>,
}

impl Unmatched<'_> {
    pub(super) fn rows(
        &mut self,
        kind: JoinKind,
        inputs: [Input; 2],
        indexes: [&Index; 2],
        tests: &super::super::residual::Tests,
        matched: &super::Matched,
    ) -> Result<Vec<OutputPort>, Error> {
        let mut summands = Vec::new();
        let preserved = match kind {
            JoinKind::Left => 0..1,
            JoinKind::Right => 1..2,
            JoinKind::Full => 0..2,
            _ => unreachable!("antijoin branches for right and full joins"),
        };
        for i in preserved {
            let current = indexes[i];
            let other = indexes[1 - i];
            let mut input = inputs[i];
            let missing = inputs[1 - i].row;
            let left = i == 0;
            let input_tests = if left { &tests.left } else { &tests.right };
            if !input_tests.is_empty() || !tests.pair.is_empty() {
                let offset = if left { 0 } else { indexes[0].width };
                let extra = tests.extra_keys(input_tests, offset..offset + current.width);
                summands.push(self.filtered_rows(input, missing, offset, left, matched, &extra)?);
                continue;
            }
            let output = self.edit.node(current.operator)?.edge("outputType")?;
            let anti = self.edit.append_operator(
                self.edit.circuit().root_id(),
                current.operator,
                OperatorKind::StreamAntiJoin,
                &[port(current.operator), port(other.operator)],
                [("outputType", edge(output))],
            )?;
            self.operators.push(anti);
            summands.push(self.extend(anti, current, missing, left)?);
            if let Some(filter) =
                input.filter_keys(self.edit, KeyFilter::Null, self.position, self.next)?
            {
                self.operators.push(filter);
                let offset = if left { 0 } else { other.width };
                let remainder = index(
                    self.edit,
                    &input,
                    IndexMode::NullRemainder {
                        result: self.result,
                        offset,
                        left,
                    },
                    self.position,
                    self.next,
                )?;
                self.operators.push(remainder.operator);
                summands.push(self.extend(remainder.operator, &remainder, missing, left)?);
            }
        }
        Ok(summands)
    }

    fn extend(
        &mut self,
        input: NodeId,
        index: &Index,
        missing_row: TypeId,
        left: bool,
    ) -> Result<OutputPort, Error> {
        let edit = &mut *self.edit;
        let key = edit.reference_type(index.key)?;
        let data = edit.reference_type(index.payload)?;
        let pair = edit.tuple_type(key.into(), true, [key.into(), data.into()])?;
        let name = CircuitEditor::next_variable_name(self.next)?;
        let path = edit.named_variable(pair, &name)?;
        let parameter = if left {
            located(edit, path, self.position)?
        } else {
            path
        };
        let mut present = Vec::with_capacity(index.width);
        for (component, ordinal) in index.columns() {
            // Flattening deep-copies the indexed row expression for each field.
            let copy = edit.named_variable(pair, &name)?;
            let reference = edit.tuple_field(copy, component)?;
            let tuple = edit.dereference(reference)?;
            let field = edit.tuple_field(tuple, ordinal)?;
            present.push(edit.clone_if_needed(field)?);
        }
        let mut absent = Vec::new();
        for ty in edit.node(missing_row.into())?.edges("tupFields")? {
            let ty = edit.type_id(ty)?;
            // Flattening copies a VARIANT literal using its canonical nullable type.
            let nullable = if edit.type_kind(ty)? == TypeKind::Variant {
                edit.variant_type(ty.into(), true)?
            } else {
                edit.with_nullability(ty, true)?
            };
            absent.push(edit.typed_null(nullable)?);
        }
        let (first, second) = if left {
            (present, absent)
        } else {
            (absent, present)
        };
        let mut fields: Vec<ExpressionId> = Vec::with_capacity(first.len() + second.len());
        for (i, value) in first.into_iter().chain(second).enumerate() {
            let ty = edit.tuple_field_type(self.result, i)?;
            fields.push(edit.cast(value.into(), value, ty)?);
        }
        let body = edit.tuple_expr(pair.into(), false, &fields)?;
        let function = edit.closure_from_variables(body, &[parameter])?;
        let output = edit.zset_type(self.result)?;
        let map = edit.append_operator(
            edit.circuit().root_id(),
            input,
            OperatorKind::Map,
            &[port(input)],
            [("outputType", edge(output)), ("function", edge(function))],
        )?;
        self.operators.push(map);
        Ok(port(map))
    }

    /// Subtract the preserved rows that actually matched, using both equality
    /// keys and predicate dependencies. Two rows sharing the equality key can
    /// have different outcomes for the rest of ON.
    fn filtered_rows(
        &mut self,
        input: Input,
        missing: TypeId,
        offset: usize,
        left: bool,
        matched: &super::Matched,
        extra: &[usize],
    ) -> Result<OutputPort, Error> {
        let mut keys = input.keys.to_vec();
        keys.extend(extra.iter().map(|&index| super::KeyColumn {
            index,
            position: self.position,
            common_type: None,
            match_nulls: false,
        }));
        let edit = &mut *self.edit;
        let path = edit.variable(matched.row_reference, self.next)?;
        let path = if left {
            located(edit, path, self.position)?
        } else {
            path
        };
        let shared = edit.dereference(path)?;
        let mut fields = Vec::with_capacity(keys.len());
        for key in &keys {
            let column = offset + key.index;
            let tuple = if left {
                shared
            } else {
                edit.dereference(path)?
            };
            let field = edit.tuple_field(tuple, column)?;
            let field = edit.clone_if_needed(field)?;
            let target = edit.tuple_field_type(self.result, column)?;
            let site = if left {
                field
            } else {
                located(edit, field, self.position)?
            };
            fields.push(edit.cast(site.into(), field, target)?);
        }
        let key = edit.tuple_expr(path.into(), false, &fields)?;
        let empty = edit.tuple_expr(path.into(), false, &[])?;
        let matched_keys = super::index::map_index(edit, matched.pairs, path, key, empty)?;
        let preserved = index(
            edit,
            &Input {
                keys: &keys,
                ..input
            },
            IndexMode::Preserved {
                result: self.result,
                offset,
                left,
            },
            self.position,
            self.next,
        )?;
        let ty = edit.node(preserved.operator)?.edge("outputType")?;
        let anti = edit.append_operator(
            edit.circuit().root_id(),
            preserved.operator,
            OperatorKind::StreamAntiJoin,
            &[port(preserved.operator), port(matched_keys)],
            [("outputType", edge(ty))],
        )?;
        self.operators
            .extend([matched_keys, preserved.operator, anti]);
        self.extend_filtered(anti, &preserved, missing, left)
    }

    fn extend_filtered(
        &mut self,
        anti: NodeId,
        preserved: &Index,
        missing: TypeId,
        left: bool,
    ) -> Result<OutputPort, Error> {
        let edit = &mut *self.edit;
        let key = edit.reference_type(preserved.key)?;
        let data = edit.reference_type(preserved.payload)?;
        let pair = edit.tuple_type(key.into(), true, [key.into(), data.into()])?;
        let var = edit.variable(pair, self.next)?;
        let key_ref = edit.tuple_field(var, 0)?;
        let data_ref = edit.tuple_field(var, 1)?;
        let mut present = Vec::new();
        preserved.append_fields(edit, key_ref, data_ref, &mut present)?;
        let absent = edit.node(missing.into())?.edges("tupFields")?.len();
        let start = if left { preserved.width } else { 0 };
        let mut nulls = Vec::with_capacity(absent);
        for i in start..start + absent {
            let ty = edit.tuple_field_type(self.result, i)?;
            nulls.push(edit.typed_null(ty)?);
        }
        let (mut first, second) = if left {
            (present, nulls)
        } else {
            (nulls, present)
        };
        first.extend(second);
        let body = edit.tuple_expr(var.into(), false, &first)?;
        let function = edit.closure_from_variables(body, &[var])?;
        let output = edit.zset_type(self.result)?;
        let map = edit.append_operator(
            edit.circuit().root_id(),
            anti,
            OperatorKind::Map,
            &[port(anti)],
            [("outputType", edge(output)), ("function", edge(function))],
        )?;
        self.operators.push(map);
        Ok(port(map))
    }
}
