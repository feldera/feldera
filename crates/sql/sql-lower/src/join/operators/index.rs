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
    pub(super) key_column: Option<usize>,
}

#[derive(Clone, Copy)]
pub(super) struct Input {
    pub(super) operator: NodeId,
    pub(super) row: TypeId,
    pub(super) key_column: Option<usize>,
    match_nulls: bool,
}

pub(super) enum KeyFilter {
    Null,
    NonNull,
}

impl Input {
    pub(super) fn read(
        edit: &CircuitEditor,
        stream: &Stream,
        key_column: Option<usize>,
        match_nulls: bool,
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
            key_column,
            match_nulls,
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
        let Some(column) = self.key_column else {
            return Ok(None);
        };
        let ty = edit.tuple_field_type(self.row, column)?;
        if self.match_nulls || !edit.nullable(ty)? {
            return Ok(None);
        }
        let path = variable(edit, self.row, next, position)?;
        let row = edit.dereference(path)?;
        let field = edit.tuple_field(row, column)?;
        let null = edit.null_test(field)?;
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

pub(super) enum IndexMode {
    Equality(Option<TypeId>),
    LeftJoin {
        key: Option<TypeId>,
        optional_payload: bool,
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
        key_column,
        ..
    } = *input;
    let width = edit.node(row.into())?.edges("tupFields")?.len();
    let path = if matches!(mode, IndexMode::NullRemainder { left: false, .. }) {
        let reference = edit.reference_type(row)?;
        edit.variable(reference, next)?
    } else {
        variable(edit, row, next, position)?
    };
    let mut keys = Vec::new();
    if let Some(i) = key_column {
        let tuple = edit.dereference(path)?;
        let field = edit.tuple_field(tuple, i)?;
        let field = if matches!(mode, IndexMode::Equality(_)) {
            located(edit, field, position)?
        } else {
            field
        };
        let field = edit.clone_if_needed(field)?;
        let ty = match mode {
            IndexMode::Equality(ty) => ty,
            IndexMode::LeftJoin { key, .. } => key,
            IndexMode::NullRemainder { .. } => None,
        };
        keys.push(if let Some(ty) = ty {
            edit.cast(field.into(), field, ty)?
        } else {
            field
        });
    }
    let key = edit.tuple_expr(path.into(), false, &keys)?;
    let key = if matches!(mode, IndexMode::Equality(_)) {
        located(edit, key, position)?
    } else {
        key
    };
    let mut fields = Vec::new();
    let tuple = edit.dereference(path)?;
    for i in 0..width {
        if Some(i) != key_column {
            let field = edit.tuple_field(tuple, i)?;
            let field = edit.clone_if_needed(field)?;
            let field = if let IndexMode::NullRemainder { result, offset, .. } = mode {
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
    Ok(Index {
        operator,
        key,
        payload,
        width,
        key_column,
    })
}

impl Index {
    /// Reconstruct the original column order from the key and payload tuples.
    pub(super) fn columns(&self) -> impl Iterator<Item = (usize, usize)> + '_ {
        let mut next_payload = 0;
        (0..self.width).map(move |column| {
            if Some(column) == self.key_column {
                (0, 0)
            } else {
                let ordinal = next_payload;
                next_payload += 1;
                (1, ordinal)
            }
        })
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
