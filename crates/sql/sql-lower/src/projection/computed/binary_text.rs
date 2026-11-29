//! Lower binary string decoders. GUNZIP takes an unbounded VARBINARY.
use super::{Computed, Operand};
use crate::{
    closure::ExpressionInputs, projection::interval_count::cast, source_table::Ids, Error,
};
use feldera_sql_rel_model::{
    expressions::ExprId,
    operators::BinaryText,
    program::Program,
    types::{Precision, SqlType, TypeKind},
};
use serde_json::Value;

pub(super) struct Decode {
    function: BinaryText,
    argument: Operand,
    input: SqlType,
}

impl Decode {
    pub(super) fn resolve(
        program: &Program,
        function: BinaryText,
        id: ExprId,
        result: &SqlType,
        budget: &mut usize,
        depth: usize,
    ) -> Result<Self, Error> {
        let input = &program.table.type_table.types
            [program.expressions.expressions[id.0 as usize].ty.0 as usize];
        if function.result(input).as_ref() != Some(result) {
            return Err(Error(format!("invalid {} signature", function.name())));
        }
        Ok(Self {
            function,
            argument: Operand::resolve(program, id, budget, depth)?,
            input: input.clone(),
        })
    }

    pub(super) fn digest(&self) -> String {
        format!(
            "{}({})",
            self.function.name().to_ascii_lowercase(),
            self.argument.digest()
        )
    }

    pub(super) fn sql(
        &self,
        column: &impl Fn(usize, u8) -> Result<String, Error>,
    ) -> Result<String, Error> {
        Ok(format!(
            "{}({})",
            self.function.name(),
            self.argument.sql(column, 0)?
        ))
    }

    pub(super) fn lower(
        &self,
        ids: &mut Ids,
        expr: &Computed,
        row: &mut dyn ExpressionInputs,
    ) -> Result<Value, Error> {
        let cast_binary = self.function == BinaryText::Gunzip
            && !matches!(
                self.input.kind,
                TypeKind::Binary {
                    fixed: false,
                    length: Precision::Unspecified
                }
            );
        if !cast_binary && self.argument.is_null_literal() {
            let mut literal = ids.generated("DBSPStringLiteral");
            literal["type"] = expr.result.node(ids);
            literal["charset"] = "UTF-8".into();
            return Ok(literal);
        }
        let mut argument = self.argument.lower(ids, row)?;
        if cast_binary {
            let mut ty = match argument.get("position") {
                Some(position) => ids.node("DBSPTypeBinary", position),
                None => ids.generated("DBSPTypeBinary"),
            };
            ty["code"] = "BYTES".into();
            ty["fixed"] = false.into();
            ty["precision"] = (-1).into();
            ty["mayBeNull"] = self.input.nullable.into();
            argument = cast(ids, &expr.position, argument, ty);
        }
        let suffix = if self.input.nullable { 'N' } else { '_' };
        let name = format!("{}{suffix}", self.function.name().to_ascii_lowercase());
        Ok(expr.apply(ids, &name, vec![argument]))
    }
}
