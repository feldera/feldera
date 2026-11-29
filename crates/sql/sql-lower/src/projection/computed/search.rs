//! Expand a bounded integer SEARCH into the two comparisons that DBSP evaluates.

use super::Operand;
use crate::{closure::RowParameter, integer::SignedInteger, source_table::Ids, Error};
use feldera_sql_ir::TypeKind as CircuitType;
use feldera_sql_rel_model::{
    expression_objects::ObjectKind,
    expressions::ExprId,
    literals::LiteralValue,
    program::Program,
    search::{SearchBound, UnknownAs},
    types::{IntegerWidth, SqlType, TypeKind},
};
use serde_json::Value;

struct Endpoint {
    value: SignedInteger,
    closed: bool,
}

impl Endpoint {
    fn read(bound: &SearchBound, width: IntegerWidth) -> Result<Self, Error> {
        let SearchBound::Bounded { closed, literal } = bound else {
            return Err(Error("expected a finite SEARCH endpoint".into()));
        };
        let LiteralValue::Integer { value } = &literal.value else {
            return Err(Error("expected an integer SEARCH endpoint".into()));
        };
        let value = value
            .parse()
            .map_err(|_| Error("integer SEARCH endpoint exceeds BIGINT".into()))?;
        Ok(Self {
            value: SignedInteger { width, value },
            closed: *closed,
        })
    }

    fn digest(&self) -> String {
        match self.value.width {
            IntegerWidth::I64 => format!("{}L:BIGINT", self.value.value),
            _ => self.value.digest(),
        }
    }
}

pub(super) struct IntegerRange {
    operand: Operand,
    nullable: bool,
    lower: Endpoint,
    upper: Endpoint,
}

impl IntegerRange {
    pub(super) fn resolve(
        program: &Program,
        input: ExprId,
        bounds: ExprId,
        result: &SqlType,
        budget: &mut usize,
        depth: usize,
    ) -> Result<Self, Error> {
        let expression = &program.expressions.expressions[input.0 as usize];
        let argument = &program.expressions.expressions[bounds.0 as usize];
        let ObjectKind::SearchArgument {
            null_as: UnknownAs::Unknown,
            ranges,
        } = &argument.kind
        else {
            return Err(Error("expected a NULL-preserving SEARCH argument".into()));
        };
        let [range] = ranges.as_slice() else {
            return Err(Error("expected one contiguous SEARCH range".into()));
        };
        let ty = &program.table.type_table.types[expression.ty.0 as usize];
        let TypeKind::Integer {
            signed: true,
            width,
        } = ty.kind
        else {
            return Err(Error("expected signed integer SEARCH operands".into()));
        };
        if program.table.type_table.types[argument.ty.0 as usize].kind != ty.kind
            || !matches!(result.kind, TypeKind::Boolean {})
            || ty.nullable != result.nullable
        {
            return Err(Error("inconsistent SEARCH range or result type".into()));
        }
        let lower = Endpoint::read(&range.lower, width)?;
        let upper = Endpoint::read(&range.upper, width)?;
        if lower.value.value >= upper.value.value {
            return Err(Error(
                "expected a SEARCH range with distinct endpoints".into(),
            ));
        }
        let operand = Operand::resolve(program, input, budget, depth)?;
        // Reading the operand for each endpoint is valid for a column or its
        // implicit coercion. Other expressions may require single evaluation.
        if !matches!(&operand, Operand::Column(_))
            && !matches!(&operand, Operand::Call(call) if matches!(call.call, super::Call::TypedCast { argument: Operand::Column(_), .. }))
        {
            return Err(Error(
                "expected a column or a coerced column in SEARCH".into(),
            ));
        }
        Ok(Self {
            operand,
            nullable: ty.nullable,
            lower,
            upper,
        })
    }

    pub(super) fn digest(&self) -> String {
        let open = if self.lower.closed { '[' } else { '(' };
        let close = if self.upper.closed { ']' } else { ')' };
        let suffix = if self.lower.value.width == IntegerWidth::I32 {
            String::new()
        } else {
            format!(":{}", self.lower.value.sql_type())
        };
        format!(
            "SEARCH({}, Sarg[{open}{}..{}{close}]{suffix})",
            self.operand.digest(),
            self.lower.digest(),
            self.upper.digest()
        )
    }

    pub(super) fn sql(
        &self,
        field: &impl Fn(usize, u8) -> Result<String, Error>,
    ) -> Result<String, Error> {
        let column = self.operand.sql(field, 2)?;
        let lower = if self.lower.closed { ">=" } else { ">" };
        let upper = if self.upper.closed { "<=" } else { "<" };
        Ok(format!(
            "{column} {lower} {} AND {column} {upper} {}",
            self.lower.value.value, self.upper.value.value
        ))
    }

    pub(super) fn lower(
        &self,
        ids: &mut Ids,
        row: &mut RowParameter,
        position: &Value,
    ) -> Result<Value, Error> {
        let nullable = match &self.operand {
            Operand::Column(i) => row.field_nullable(*i)?,
            _ => self.nullable,
        };
        let mut both = ids.node("DBSPBinaryExpression", position);
        both["type"] = ids.singleton(CircuitType::Bool, "BOOL", nullable);
        for (field, endpoint, opcode) in [
            (
                "left",
                &self.lower,
                if self.lower.closed { "GTE" } else { "GT" },
            ),
            (
                "right",
                &self.upper,
                if self.upper.closed { "LTE" } else { "LT" },
            ),
        ] {
            let mut comparison = ids.node("DBSPBinaryExpression", position);
            comparison["type"] = ids.singleton(CircuitType::Bool, "BOOL", nullable);
            comparison["left"] = self.operand.lower(ids, row)?;
            comparison["right"] = endpoint.value.lower(ids);
            comparison["opcode"] = opcode.into();
            both[field] = comparison;
        }
        both["opcode"] = "AND".into();
        Ok(both)
    }
}
