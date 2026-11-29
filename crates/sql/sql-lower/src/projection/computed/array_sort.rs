//! SORT_ARRAY keeps its optional direction in the plan and passes it to sqllib explicitly.
use super::Computed;
use crate::{
    closure::ExpressionInputs, projection::array::ArrayArgument, source_table::Ids,
    values::scalar::boolean_literal, Error,
};
use feldera_sql_rel_model::{
    expressions::ExprId,
    literals::LiteralValue,
    program::Program,
    types::{SqlType, TypeKind},
};
use serde_json::Value;

pub(super) struct ArraySort {
    array: ArrayArgument,
    ascending: Option<bool>,
    nullable: bool,
}

impl ArraySort {
    pub(super) fn resolve(
        program: &Program,
        args: &[ExprId],
        result: &SqlType,
        budget: &mut usize,
        depth: usize,
    ) -> Result<Self, Error> {
        let graph = &program.expressions;
        let types = &program.table.type_table.types;
        let (array, ascending) = match args {
            [array] => (*array, None),
            [array, direction] => {
                let ty = &types[graph.expressions[direction.0 as usize].ty.0 as usize];
                let Some(LiteralValue::Boolean { value }) =
                    graph.literal(*direction).map(|lit| &lit.value)
                else {
                    return Err(Error(
                        "SORT_ARRAY requires a Boolean literal for its direction".into(),
                    ));
                };
                if ty.nullable || !matches!(ty.kind, TypeKind::Boolean {}) {
                    return Err(Error("SORT_ARRAY direction has an invalid type".into()));
                }
                (*array, Some(*value))
            }
            _ => return Err(Error("SORT_ARRAY requires one or two arguments".into())),
        };
        let input = &types[graph.expressions[array.0 as usize].ty.0 as usize];
        if !matches!(input.kind, TypeKind::Array { .. } | TypeKind::Null {}) || input != result {
            return Err(Error("invalid SORT_ARRAY result type".into()));
        }
        Ok(Self {
            array: ArrayArgument::resolve_child(program, array, budget, depth)?,
            ascending,
            nullable: input.nullable,
        })
    }

    pub(super) fn digest(&self) -> String {
        let array = self.array.digest();
        match self.ascending {
            Some(flag) => format!("SORT_ARRAY({array}, {flag})"),
            None => format!("SORT_ARRAY({array})"),
        }
    }

    pub(super) fn sql(
        &self,
        column: &impl Fn(usize, u8) -> Result<String, Error>,
    ) -> Result<String, Error> {
        let array = self.array.sql(&|i| column(i, 0))?;
        let direction = match self.ascending {
            None => "",
            Some(true) => ", TRUE",
            Some(false) => ", FALSE",
        };
        Ok(format!("SORT_ARRAY({array}{direction})"))
    }

    pub(super) fn lower(
        &self,
        ids: &mut Ids,
        computed: &Computed,
        row: &mut dyn ExpressionInputs,
    ) -> Result<Value, Error> {
        if computed.result.is_null_type() {
            let mut literal = ids.generated("DBSPNullLiteral");
            literal["type"] = computed.result.node(ids);
            return Ok(literal);
        }
        let array = self.array.lower(ids, row, true)?;
        let direction = boolean_literal(ids, self.ascending.unwrap_or(true));
        let name = if self.nullable {
            "sort_arrayN"
        } else {
            "sort_array"
        };
        Ok(computed.apply(ids, name, vec![array, direction]))
    }
}
