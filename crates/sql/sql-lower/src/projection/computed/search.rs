//! Lower integer SEARCH intervals and their complements to ordered comparisons.

use super::Operand;
use crate::{closure::ExpressionInputs, integer::SignedInteger, source_table::Ids, Error};
use feldera_sql_ir::TypeKind as CircuitType;
use feldera_sql_rel_model::{
    expression_objects::ObjectKind,
    expressions::ExprId,
    literals::LiteralValue,
    operators::BooleanConnective,
    program::Program,
    search::{SearchBound, SearchRange, UnknownAs},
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

    fn comparison(&self, lower: bool) -> (&'static str, &'static str) {
        match (lower, self.closed) {
            (true, true) => (">=", "GTE"),
            (true, false) => (">", "GT"),
            (false, true) => ("<=", "LTE"),
            (false, false) => ("<", "LT"),
        }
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
    reject_null: bool,
    first: Endpoint,
    second: Endpoint,
    connective: BooleanConnective,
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
        let ObjectKind::SearchArgument { null_as, ranges } = &argument.kind else {
            return Err(Error("expected a SEARCH argument".into()));
        };
        let ty = &program.table.type_table.types[expression.ty.0 as usize];
        let TypeKind::Integer {
            signed: true,
            width,
        } = ty.kind
        else {
            return Err(Error("expected signed integer SEARCH operands".into()));
        };
        let reject_null = *null_as == UnknownAs::False;
        if *null_as == UnknownAs::True {
            return Err(Error("unsupported NULL AS TRUE integer SEARCH".into()));
        }
        if program.table.type_table.types[argument.ty.0 as usize].kind != ty.kind
            || !matches!(result.kind, TypeKind::Boolean {})
            || (ty.nullable && !reject_null) != result.nullable
        {
            return Err(Error("inconsistent SEARCH range or result type".into()));
        }
        let (first, second, connective) = match ranges.as_slice() {
            [range] => (&range.lower, &range.upper, BooleanConnective::And),
            [SearchRange {
                lower: SearchBound::Unbounded {},
                upper,
            }, SearchRange {
                lower,
                upper: SearchBound::Unbounded {},
            }] => (upper, lower, BooleanConnective::Or),
            _ => {
                return Err(Error(
                    "expected a bounded integer interval or its complement".into(),
                ));
            }
        };
        if reject_null && connective != BooleanConnective::And {
            return Err(Error(
                "expected a bounded interval for NULL AS FALSE".into(),
            ));
        }
        let first = Endpoint::read(first, width)?;
        let second = Endpoint::read(second, width)?;
        if first.value.value >= second.value.value {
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
            reject_null,
            first,
            second,
            connective,
        })
    }

    pub(super) fn connective(&self) -> BooleanConnective {
        self.connective
    }

    fn is_disjunction(&self) -> bool {
        self.connective == BooleanConnective::Or
    }

    pub(super) fn digest(&self) -> String {
        let first = self.first.digest();
        let second = self.second.digest();
        let open = |closed| if closed { '[' } else { '(' };
        let close = |closed| if closed { ']' } else { ')' };
        let intervals = if self.is_disjunction() {
            format!(
                "(-∞..{first}{}, {}{second}..+∞)",
                close(self.first.closed),
                open(self.second.closed)
            )
        } else {
            format!(
                "{}{first}..{second}{}",
                open(self.first.closed),
                close(self.second.closed)
            )
        };
        let suffix = if self.first.value.width == IntegerWidth::I32 {
            String::new()
        } else {
            format!(":{}", self.first.value.sql_type())
        };
        let null_policy = if self.reject_null {
            "; NULL AS FALSE"
        } else {
            ""
        };
        format!(
            "SEARCH({}, Sarg[{intervals}{null_policy}]{suffix})",
            self.operand.digest()
        )
    }

    fn comparisons(&self) -> [(&Endpoint, &'static str, &'static str); 2] {
        [
            (&self.first, !self.is_disjunction()),
            (&self.second, self.is_disjunction()),
        ]
        .map(|(endpoint, lower)| {
            let (symbol, opcode) = endpoint.comparison(lower);
            (endpoint, symbol, opcode)
        })
    }

    pub(super) fn sql(
        &self,
        field: &impl Fn(usize, u8) -> Result<String, Error>,
    ) -> Result<String, Error> {
        let column = self.operand.sql(field, 2)?;
        let [(first, left, _), (second, right, _)] = self.comparisons();
        Ok(format!(
            "{column} {left} {} {} {column} {right} {}",
            first.value.value,
            self.connective.sql(),
            second.value.value
        ))
    }

    /// RexUtil expands a SEARCH before combining surrounding Boolean terms.
    pub(super) fn in_connective(
        operand: &Operand,
        connective: BooleanConnective,
    ) -> Option<(&Self, &Value)> {
        let Operand::Call(call) = operand else {
            return None;
        };
        let super::Call::Search(range) = &call.call else {
            return None;
        };
        (range.connective == connective).then_some((range, &call.position))
    }

    pub(super) fn bounds(
        &self,
        ids: &mut Ids,
        row: &mut dyn ExpressionInputs,
        position: &Value,
    ) -> Result<([Value; 2], bool), Error> {
        let nullable = match &self.operand {
            Operand::Column(i) => row.field_nullable(*i)?,
            _ => self.nullable,
        };
        let lower = |(endpoint, _, opcode): (&Endpoint, _, _)| -> Result<Value, Error> {
            let mut comparison = ids.node("DBSPBinaryExpression", position);
            comparison["type"] = ids.singleton(CircuitType::Bool, "BOOL", nullable);
            comparison["left"] = self.operand.lower(ids, row)?;
            comparison["right"] = endpoint.value.lower(ids);
            comparison["opcode"] = Value::from(opcode);
            Ok(comparison)
        };
        let [first, second] = self.comparisons().map(lower);
        Ok(([first?, second?], nullable))
    }

    /// RexUtil expands NULL AS FALSE into IS NOT NULL AND the interval.
    /// Its comparisons still have nullable Boolean type before the filter
    /// converts UNKNOWN to false.
    pub(super) fn expanded_nullable(&self) -> bool {
        self.nullable
    }

    pub(super) fn null_guard(
        &self,
        ids: &mut Ids,
        row: &mut dyn ExpressionInputs,
        position: &Value,
    ) -> Result<Option<Value>, Error> {
        if !self.reject_null || !self.nullable {
            return Ok(None);
        }
        let value = self.operand.lower(ids, row)?;
        let is_null = super::null_test(ids, value);
        Ok(Some(super::negate_null_test(ids, is_null, position)))
    }

    pub(super) fn lower(
        &self,
        ids: &mut Ids,
        row: &mut dyn ExpressionInputs,
        position: &Value,
    ) -> Result<Value, Error> {
        let guard = self.null_guard(ids, row, position)?;
        let ([mut left, right], _) = self.bounds(ids, row, position)?;
        let reference = crate::view::reference(&left["type"])?;
        let mut both = ids.node("DBSPBinaryExpression", position);
        both["type"] = std::mem::replace(&mut left["type"], reference);
        both["left"] = left;
        both["right"] = right;
        both["opcode"] = self.connective.sql().into();
        let Some(guard) = guard else {
            return Ok(both);
        };
        let mut ty = ids.node("DBSPTypeBool", &super::range(0, 0, 0, 0));
        ty["code"] = "BOOL".into();
        ty["mayBeNull"] = true.into();
        let mut guarded = ids.node("DBSPBinaryExpression", position);
        guarded["type"] = ty;
        guarded["opcode"] = "AND".into();
        guarded["left"] = guard;
        guarded["right"] = both;
        Ok(guarded)
    }
}
