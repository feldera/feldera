//! Keep the time unit in the relational plan and specialize the runtime function to it.

use super::{computed::Computed, literal::ProjectedLiteral};
use crate::{source_table::Ids, Error};
use feldera_sql_rel_model::{
    expression_objects::ObjectKind,
    expressions::ExprId,
    literals::LiteralValue,
    operators::DateDiffUnit,
    program::Program,
    types::{IntegerWidth, SqlType, TypeKind},
};
use serde_json::Value;

pub(super) struct DateDiff {
    unit: DateDiffUnit,
    dates: [ProjectedLiteral; 2],
}

impl DateDiff {
    pub(super) fn resolve(
        program: &Program,
        [unit, start, end]: [ExprId; 3],
        result: &SqlType,
    ) -> Result<Self, Error> {
        let expr = &program.expressions.expressions[unit.0 as usize];
        let ty = &program.table.type_table.types[expr.ty.0 as usize];
        let ObjectKind::Literal { literal } = &expr.kind else {
            return Err(Error("expected a literal DATEDIFF unit".into()));
        };
        let name = match &literal.value {
            LiteralValue::Symbol { name, .. } => name,
            LiteralValue::Character { value } => value,
            _ => return Err(Error("unsupported DATEDIFF unit literal".into())),
        };
        let unit = DateDiffUnit::parse(name)
            .filter(|unit| {
                let (kind, value) = unit.literal();
                !ty.nullable && ty.kind == kind && value == literal.value
            })
            .ok_or_else(|| Error("invalid DATEDIFF unit or unit type".into()))?;
        let dates = [
            ProjectedLiteral::resolve(program, start)?,
            ProjectedLiteral::resolve(program, end)?,
        ];
        if dates
            .iter()
            .any(|date| !matches!(date.ty.kind, TypeKind::Date {}) || date.ty.nullable)
            || !matches!(
                result.kind,
                TypeKind::Integer {
                    width: IntegerWidth::I32,
                    signed: true
                }
            )
            || result.nullable
        {
            return Err(Error(
                "expected two required DATE operands and an INTEGER result in DATEDIFF".into(),
            ));
        }
        Ok(Self { unit, dates })
    }

    pub(super) fn render(&self, sql: bool) -> String {
        let unit = match self.unit {
            DateDiffUnit::Flag(name) if sql => name.to_owned(),
            DateDiffUnit::Flag(name) => format!("FLAG({name})"),
            DateDiffUnit::Odbc(name) => format!("_UTF-8'sql_tsi_{}'", name.to_ascii_lowercase()),
        };
        let [start, end] = &self.dates;
        if sql {
            format!("DATEDIFF({unit}, {}, {})", start.value.sql, end.value.sql)
        } else {
            format!("DATEDIFF({unit}, {}, {})", start.digest, end.digest)
        }
    }

    pub(super) fn lower(&self, ids: &mut Ids, call: &Computed) -> Result<Value, Error> {
        let [start, end] = &self.dates;
        let arguments = vec![start.lower(ids)?, end.lower(ids)?];
        let function = format!(
            "datediff_{}_Date_Date",
            self.unit.name().to_ascii_lowercase()
        );
        Ok(call.apply(ids, &function, arguments))
    }
}
