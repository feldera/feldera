//! Build DBSP indexes that separate join keys from payload fields.
use super::{port, variable};
use crate::{
    closure::{edge, located},
    view::Stream,
    Error,
};
use feldera_sql_ir::{
    CircuitEditor, ExpressionId, ExpressionKind, Field, NodeId, OperatorKind, TypeId,
};
use serde_json::Value;

pub(super) struct Index {
    pub(super) operator: NodeId,
    pub(super) key: TypeId,
    pub(super) payload: TypeId,
    pub(super) width: usize,
    column_locations: Vec<(usize, usize)>,
}

#[derive(Clone, Copy)]
pub(super) struct KeyColumn<'a> {
    pub(super) index: usize,
    pub(super) position: &'a Value,
    pub(super) common_type: Option<TypeId>,
    pub(super) match_nulls: bool,
}

#[derive(Clone, Copy)]
pub(super) struct Input<'a> {
    pub(super) operator: NodeId,
    pub(super) row: TypeId,
    pub(super) keys: &'a [KeyColumn<'a>],
}

pub(super) enum KeyFilter {
    Null,
    NonNull,
}

impl<'a> Input<'a> {
    pub(super) fn read(
        edit: &CircuitEditor,
        stream: &Stream,
        keys: &'a [KeyColumn<'a>],
    ) -> Result<Self, Error> {
        let operator = NodeId::Outer(
            stream
                .operator
                .as_u64()
                .ok_or_else(|| Error("missing join input operator".into()))?,
        );
        let ty = edit.node(operator)?.edge("outputType")?;
        let row = edit.type_id(edit.node(ty)?.edge("elementType")?)?;
        Ok(Self {
            operator,
            row,
            keys,
        })
    }

    /// For an ordinary equality or a required peer key, isolate the NULL
    /// rows. A null-safe equality between two nullable keys keeps them in
    /// the index. Filtering keeps the original tuple type until indexing.
    pub(super) fn filter_keys(
        &mut self,
        edit: &mut CircuitEditor,
        filter: KeyFilter,
        position: &Value,
        next: &mut u64,
    ) -> Result<Option<NodeId>, Error> {
        let mut columns = self
            .keys
            .iter()
            .filter(|key| !key.match_nulls)
            .map(|key| key.index)
            .collect::<Vec<_>>();
        columns.sort_unstable();
        let mut nullable = false;
        for &column in &columns {
            let ty = edit.tuple_field_type(self.row, column)?;
            nullable |= edit.nullable(ty)?;
        }
        if !nullable {
            return Ok(None);
        }
        // Java combines the NULL tests in input-column order. This can
        // differ from conjunction order, which determines index key order.
        let path = variable(edit, self.row, next, position)?;
        let mut predicate = None;
        for column in columns {
            let row = edit.dereference(path)?;
            let field = edit.tuple_field(row, column)?;
            let test = edit.null_test(field)?;
            predicate = Some(if let Some(previous) = predicate {
                let boolean = edit.empty_origin_node(
                    path.into(),
                    feldera_sql_ir::InnerKind::Type(feldera_sql_ir::TypeKind::Bool),
                    [
                        ("code", Field::Data("BOOL".into())),
                        ("mayBeNull", Field::Data(false.into())),
                    ],
                )?;
                edit.make_expr(
                    path.into(),
                    ExpressionKind::Binary,
                    edit.type_id(boolean)?,
                    [
                        ("opcode", Field::Data("OR".into())),
                        ("left", edge(previous)),
                        ("right", edge(test)),
                    ],
                )?
            } else {
                test
            });
        }
        let null = predicate.expect("at least one nullable key");
        let keep = if matches!(filter, KeyFilter::Null) {
            null
        } else {
            edit.make_expr(
                null.into(),
                ExpressionKind::Unary,
                edit.expression_type(null)?,
                [
                    ("source", edge(null)),
                    ("opcode", Field::Data("NOT".into())),
                ],
            )?
        };
        let function = edit.closure_from_variables(keep, &[path])?;
        let output = edit.node(self.operator)?.edge("outputType")?;
        self.operator = edit.append_operator(
            edit.circuit().root_id(),
            self.operator,
            OperatorKind::Filter,
            &[port(self.operator)],
            [("outputType", edge(output)), ("function", edge(function))],
        )?;
        Ok(Some(self.operator))
    }
}

pub(super) enum IndexMode<'a> {
    Equality,
    LeftJoin {
        types: &'a [TypeId],
        optional_payload: bool,
    },
    Preserved {
        result: TypeId,
        offset: usize,
        left: bool,
    },
    NullRemainder {
        result: TypeId,
        offset: usize,
        left: bool,
    },
}

pub(super) fn index(
    edit: &mut CircuitEditor,
    input: &Input,
    mode: IndexMode,
    position: &Value,
    next: &mut u64,
) -> Result<Index, Error> {
    let Input {
        operator: source,
        row,
        keys,
    } = *input;
    let width = edit.node(row.into())?.edges("tupFields")?.len();
    let mut key_ordinals = vec![None; width];
    for (ordinal, key) in keys.iter().enumerate() {
        key_ordinals
            .get_mut(key.index)
            .ok_or_else(|| Error("predicate column outside preserved input".into()))?
            .get_or_insert(ordinal);
    }
    let path = if matches!(
        mode,
        IndexMode::NullRemainder { left: false, .. } | IndexMode::Preserved { left: false, .. }
    ) {
        let reference = edit.reference_type(row)?;
        edit.variable(reference, next)?
    } else {
        variable(edit, row, next, position)?
    };
    let mut key_fields = Vec::with_capacity(keys.len());
    let shared_row = (!keys.is_empty() && !matches!(mode, IndexMode::Equality))
        .then(|| edit.dereference(path))
        .transpose()?;
    for (ordinal, key) in keys.iter().enumerate() {
        let tuple = match shared_row {
            Some(tuple) => tuple,
            None => edit.dereference(path)?,
        };
        let field = edit.tuple_field(tuple, key.index)?;
        let field = if matches!(mode, IndexMode::Equality) {
            located(edit, field, key.position)?
        } else {
            field
        };
        let field = edit.clone_if_needed(field)?;
        let target = match mode {
            IndexMode::Equality => key.common_type,
            IndexMode::LeftJoin { types, .. } => Some(types[ordinal]),
            IndexMode::NullRemainder { .. } => None,
            IndexMode::Preserved { result, offset, .. } => {
                Some(edit.tuple_field_type(result, offset + key.index)?)
            }
        };
        key_fields.push(if let Some(ty) = target {
            edit.cast(field.into(), field, ty)?
        } else {
            field
        });
    }
    let key = edit.tuple_expr(path.into(), false, &key_fields)?;
    let key = if matches!(mode, IndexMode::Equality) {
        located(edit, key, position)?
    } else {
        key
    };
    let mut fields = Vec::new();
    let mut column_locations = Vec::with_capacity(width);
    let tuple = edit.dereference(path)?;
    for (i, ordinal) in key_ordinals.into_iter().enumerate() {
        if let Some(ordinal) = ordinal {
            column_locations.push((0, ordinal));
        } else {
            column_locations.push((1, fields.len()));
            let field = edit.tuple_field(tuple, i)?;
            let field = edit.clone_if_needed(field)?;
            let field = if let IndexMode::NullRemainder { result, offset, .. }
            | IndexMode::Preserved { result, offset, .. } = mode
            {
                let ty = edit.tuple_field_type(result, offset + i)?;
                edit.cast(field.into(), field, ty)?
            } else {
                field
            };
            fields.push(field);
        }
    }
    let data = edit.tuple_expr(path.into(), false, &fields)?;
    let data = if matches!(
        mode,
        IndexMode::LeftJoin {
            optional_payload: true,
            ..
        }
    ) {
        edit.some_at(data.into(), data)?
    } else {
        data
    };
    let operator = map_index(edit, source, path, key, data)?;
    let key = edit.expression_type(key)?;
    let payload = edit.expression_type(data)?;
    Ok(Index {
        operator,
        key,
        payload,
        width,
        column_locations,
    })
}

pub(super) fn map_index(
    edit: &mut CircuitEditor,
    source: NodeId,
    path: ExpressionId,
    key: ExpressionId,
    data: ExpressionId,
) -> Result<NodeId, Error> {
    let pair = edit.tuple_expr(path.into(), true, &[key, data])?;
    let function = edit.closure_from_variables(pair, &[path])?;
    let key = edit.expression_type(key)?;
    let payload = edit.expression_type(data)?;
    let stream = edit.indexed_zset_type(pair.into(), key, payload)?;
    let operator = edit.append_operator(
        edit.circuit().root_id(),
        source,
        OperatorKind::MapIndex,
        &[port(source)],
        [("outputType", edge(stream)), ("function", edge(function))],
    )?;
    Ok(operator)
}

impl Index {
    /// Reconstruct the original column order from the key and payload tuples.
    pub(super) fn columns(&self) -> impl Iterator<Item = (usize, usize)> + '_ {
        self.column_locations.iter().copied()
    }

    pub(super) fn append_fields(
        &self,
        edit: &mut CircuitEditor,
        key: ExpressionId,
        data: ExpressionId,
        fields: &mut Vec<ExpressionId>,
    ) -> Result<(), Error> {
        let nullable = edit.nullable(self.payload)?;
        for (component, index) in self.columns() {
            let variable = [key, data][component];
            let row = edit.dereference(variable)?;
            let field = edit.tuple_field(row, index)?;
            let field = edit.clone_if_needed(field)?;
            fields.push(if nullable {
                let row = edit.dereference(data)?;
                let missing = edit.null_test(row)?;
                let present = edit.some_at(field.into(), field)?;
                let absent = edit.typed_null(edit.expression_type(present)?)?;
                edit.make_expr(
                    key.into(),
                    ExpressionKind::If,
                    edit.expression_type(absent)?,
                    [
                        ("condition", edge(missing)),
                        ("positive", edge(absent)),
                        ("negative", edge(present)),
                    ],
                )?
            } else {
                field
            });
        }
        Ok(())
    }
}
