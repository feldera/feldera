//! The equality keys of a join retain SQL operand order in the Rex digest.
//! Each index takes the corresponding key columns in conjunction order.
use super::residual::{field, Test, Tests};
use super::{expression_range, expressions, Error};
use feldera_sql_rel_model::{
    expression_objects::ObjectKind, expressions::ExprId, literals::LiteralValue,
    operators::OperatorObject, program::Program,
};
use serde_json::Value;
use std::collections::HashSet;

#[derive(Clone, Copy, PartialEq, Eq)]
pub(super) enum KeyNulls {
    Required,
    Filter,
    Match,
}

pub(super) struct Equality {
    pub(super) left: usize,
    pub(super) right: usize,
    pub(super) position: Value,
    pub(super) symbol: &'static str,
    pub(super) nulls: KeyNulls,
}

pub(super) struct Predicate {
    pub(super) keys: Vec<Equality>,
    pub(super) digest: String,
    pub(super) sql: String,
    pub(super) tests: Tests,
    pub(super) position: Value,
}

pub(super) fn call(program: &Program, id: ExprId) -> Result<(&str, &[ExprId]), Error> {
    let expr = &program.expressions.expressions[id.0 as usize];
    let ObjectKind::Call {
        operator,
        arguments,
    } = &expr.kind
    else {
        return Err(Error("expected a join condition call".into()));
    };
    let operator = &program.expressions.operators[operator.0 as usize];
    match &program.expressions.operator_objects[operator.object.0 as usize] {
        OperatorObject::Builtin {
            registry,
            registry_version,
            key,
        } if registry == "calcite-s1-fixture" && registry_version == "1" => Ok((key, arguments)),
        _ => Err(Error("unsupported join operator registry".into())),
    }
}

impl Predicate {
    pub(super) fn is_unconditional(&self) -> bool {
        self.keys.is_empty()
            && self.tests.left.is_empty()
            && self.tests.right.is_empty()
            && self.tests.pair.is_empty()
    }

    pub(super) fn read(
        program: &Program,
        root: u32,
        left_width: usize,
        column: impl Fn(usize) -> Result<String, Error>,
    ) -> Result<Self, Error> {
        let [id] = expressions(program, root)? else {
            return Err(Error("join requires one ON condition".into()));
        };
        let expr = &program.expressions.expressions[id.0 as usize];
        let position = expression_range(&expr.position);
        if matches!(&expr.kind, ObjectKind::Literal { literal } if literal.value == (LiteralValue::Boolean { value: true }))
        {
            return Ok(Self {
                keys: vec![],
                digest: "true".into(),
                sql: "TRUE".into(),
                tests: Tests::default(),
                position,
            });
        }
        let (key, arguments) = call(program, *id)?;
        let conjunction = key == "SqlStdOperatorTable.AND";
        let terms = if conjunction {
            arguments
        } else {
            std::slice::from_ref(id)
        };
        if terms.is_empty() {
            return Err(Error("empty join predicate".into()));
        }
        let mut keys = Vec::with_capacity(terms.len());
        let mut sql = Vec::new();
        let mut tests = Tests::default();
        let mut digests = Vec::with_capacity(terms.len());
        let mut left = HashSet::new();
        let mut right = HashSet::new();
        for &term in terms {
            let Some((key, digest)) = Equality::read(program, term, left_width)? else {
                let (test, scope, digest, condition) =
                    Test::read(program, term, left_width, &column)?;
                tests.add(scope, test);
                digests.push(digest);
                // The range expands to AND. As a right operand it retains its grouping.
                if !sql.is_empty() && call(program, term)?.0 == "SqlStdOperatorTable.SEARCH" {
                    sql.push(format!("({condition})"));
                } else {
                    sql.push(condition);
                }
                continue;
            };
            if !left.insert(key.left) || !right.insert(key.right) {
                return Err(Error(
                    "repeated join key requires predicate simplification".into(),
                ));
            }
            sql.push(format!(
                "{} {} {}",
                column(key.left)?,
                key.symbol,
                column(left_width + key.right)?
            ));
            keys.push(key);
            digests.push(digest);
        }
        let digest = if conjunction {
            format!("AND({})", digests.join(", "))
        } else {
            digests.pop().expect("one condition")
        };
        Ok(Self {
            keys,
            tests,
            sql: sql.join(" AND "),
            digest,
            position,
        })
    }
}

impl Equality {
    fn read(
        program: &Program,
        id: ExprId,
        left_width: usize,
    ) -> Result<Option<(Self, String)>, Error> {
        let (key, arguments) = call(program, id)?;
        let symbol = match key {
            "SqlStdOperatorTable.EQUALS" => "=",
            "SqlStdOperatorTable.IS_NOT_DISTINCT_FROM" => "IS NOT DISTINCT FROM",
            _ => return Ok(None),
        };
        let [a, b] = arguments else {
            return Err(Error("equality requires two join operands".into()));
        };
        let (Some(a_field), Some(b_field)) = (field(program, *a), field(program, *b)) else {
            return Ok(None);
        };
        let (left, right) = (a_field.min(b_field), a_field.max(b_field));
        if left >= left_width || right < left_width {
            return Ok(None);
        }
        let ty = |id: ExprId| {
            &program.table.type_table.types
                [program.expressions.expressions[id.0 as usize].ty.0 as usize]
        };
        let (a_type, b_type) = (ty(*a), ty(*b));
        if a_type.kind != b_type.kind {
            return Err(Error("join keys require a common scalar type".into()));
        }
        let equality = Equality {
            position: expression_range(&program.expressions.expressions[id.0 as usize].position),
            left,
            right: right - left_width,
            symbol,
            nulls: match (a_type.nullable, b_type.nullable) {
                (false, false) => KeyNulls::Required,
                (true, true) if symbol == "IS NOT DISTINCT FROM" => KeyNulls::Match,
                _ => KeyNulls::Filter,
            },
        };
        Ok(Some((
            equality,
            format!("{symbol}(${a_field}, ${b_field})"),
        )))
    }
}
