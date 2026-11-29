//! Lower LIKE and ILIKE after binding, including explicit SQL escapes.

use super::{Computed, Operand};
use crate::{closure::ExpressionInputs, source_table::Ids, Error};
use feldera_sql_ir::TypeKind as CircuitType;
use feldera_sql_rel_model::{
    expressions::ExprId,
    program::Program,
    types::{SqlType, TypeKind},
};
use serde_json::Value;

struct Argument {
    value: Operand,
    untyped_null: bool,
    nullable: bool,
}

impl Argument {
    fn sql(
        &self,
        column: &impl Fn(usize, u8) -> Result<String, Error>,
        precedence: u8,
    ) -> Result<String, Error> {
        match &self.value {
            Operand::Literal(literal) if !literal.value.is_null() => Ok(literal.sql()),
            other => other.sql(column, precedence),
        }
    }
}

pub(super) struct Pattern {
    name: &'static str,
    text: Argument,
    pattern: Argument,
    escape: Option<Argument>,
}

impl Pattern {
    pub(super) fn resolve(
        program: &Program,
        name: &'static str,
        args: &[ExprId],
        result: &SqlType,
        budget: &mut usize,
        depth: usize,
    ) -> Result<Self, Error> {
        let [text, pattern, rest @ ..] = args else {
            return Err(Error(format!("{name} requires a text and pattern")));
        };
        if rest.len() > 1 {
            return Err(Error(format!("{name} takes at most one escape argument")));
        }
        let mut argument = |id: ExprId| {
            let expression = &program.expressions.expressions[id.0 as usize];
            let ty = &program.table.type_table.types[expression.ty.0 as usize];
            if !matches!(ty.kind, TypeKind::Character { .. } | TypeKind::Null {}) {
                return Err(Error(format!("{name} requires character operands")));
            }
            Ok(Argument {
                value: Operand::resolve(program, id, budget, depth)?,
                untyped_null: matches!(ty.kind, TypeKind::Null {}),
                nullable: ty.nullable,
            })
        };
        let predicate = Self {
            name,
            text: argument(*text)?,
            pattern: argument(*pattern)?,
            escape: rest.first().copied().map(argument).transpose()?,
        };
        if !matches!(result.kind, TypeKind::Boolean {})
            || result.nullable != predicate.arguments().any(|arg| arg.nullable)
        {
            return Err(Error(format!("invalid {name} result type")));
        }
        Ok(predicate)
    }

    fn arguments(&self) -> impl Iterator<Item = &Argument> {
        [&self.text, &self.pattern].into_iter().chain(&self.escape)
    }

    pub(super) fn digest(&self) -> String {
        let terms: Vec<_> = self.arguments().map(|arg| arg.value.digest()).collect();
        format!("{}({})", self.name, terms.join(", "))
    }

    pub(super) fn sql(
        &self,
        column: &impl Fn(usize, u8) -> Result<String, Error>,
        negated: bool,
    ) -> Result<String, Error> {
        let negation = if negated { "NOT " } else { "" };
        let mut sql = format!(
            "{} {negation}{} {}",
            self.text.sql(column, 2)?,
            self.name,
            self.pattern.sql(column, 3)?
        );
        if let Some(escape) = &self.escape {
            sql.push_str(" ESCAPE ");
            sql.push_str(&escape.sql(column, 3)?);
        }
        Ok(sql)
    }

    pub(super) fn lower(
        &self,
        ids: &mut Ids,
        row: &mut dyn ExpressionInputs,
        call: &Computed,
    ) -> Result<Value, Error> {
        // The Java compiler casts untyped NULL to VARCHAR before checking
        // strictness. A typed NULL literal folds directly to a Boolean NULL.
        if self
            .arguments()
            .any(|arg| !arg.untyped_null && arg.value.is_null_literal())
        {
            let mut literal = ids.generated("DBSPBoolLiteral");
            literal["type"] = call.result.type_node_with_origin(ids, true);
            return Ok(literal);
        }
        let arity = if self.escape.is_some() { 3 } else { 2 };
        let mut function = format!("{}{arity}", self.name.to_ascii_lowercase());
        let mut args = Vec::with_capacity(arity);
        for arg in self.arguments() {
            let mut value = arg.value.lower(ids, row)?;
            let nullable = match arg.value {
                Operand::Column(i) => row.field_nullable(i)?,
                _ => arg.nullable,
            };
            function.push(if nullable { 'N' } else { '_' });
            if arg.untyped_null {
                let mut cast = ids.generated("DBSPCastExpression");
                cast["type"] = ids.singleton(CircuitType::String, "STRING", true);
                cast["source"] = value;
                cast["safe"] = "SqlUnsafe".into();
                value = cast;
            }
            args.push(value);
        }
        Ok(call.apply(ids, &function, args))
    }
}
