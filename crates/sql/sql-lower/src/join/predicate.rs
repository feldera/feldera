//! The equality keys of a join retain SQL operand order in the Rex digest.
//! Each index takes the corresponding key columns in conjunction order.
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
    pub(super) position: Value,
}

fn call(program: &Program, id: ExprId) -> Result<(&str, &[ExprId]), Error> {
    let expr = &program.expressions.expressions[id.0 as usize];
    let ObjectKind::Call {
        operator,
        arguments,
    } = &expr.kind
    else {
        return Err(Error("expected a join equality".into()));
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
    pub(super) fn read(program: &Program, root: u32, left_width: usize) -> Result<Self, Error> {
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
        let mut digests = Vec::with_capacity(terms.len());
        let mut left = HashSet::new();
        let mut right = HashSet::new();
        for &term in terms {
            let (key, digest) = Equality::read(program, term, left_width)?;
            if !left.insert(key.left) || !right.insert(key.right) {
                return Err(Error(
                    "repeated join key requires predicate simplification".into(),
                ));
            }
            keys.push(key);
            digests.push(digest);
        }
        let digest = if conjunction {
            format!("AND({})", digests.join(", "))
        } else {
            digests.pop().expect("one equality")
        };
        Ok(Self {
            keys,
            digest,
            position,
        })
    }
}

impl Equality {
    fn read(program: &Program, id: ExprId, left_width: usize) -> Result<(Self, String), Error> {
        let (key, arguments) = call(program, id)?;
        let symbol = match key {
            "SqlStdOperatorTable.EQUALS" => "=",
            "SqlStdOperatorTable.IS_NOT_DISTINCT_FROM" => "IS NOT DISTINCT FROM",
            _ => return Err(Error("unsupported join comparison".into())),
        };
        let [a, b] = arguments else {
            return Err(Error("equality requires two join operands".into()));
        };
        let field = |id: &feldera_sql_rel_model::expressions::ExprId| {
            let column = &program.expressions.expressions[id.0 as usize];
            let ObjectKind::InputRef { object } = column.kind else {
                return Err(Error("expected direct join key columns".into()));
            };
            let reference = &program.table.objects[object.0 as usize];
            Ok((
                reference.field as usize,
                &program.table.type_table.types[reference.ty.0 as usize],
            ))
        };
        let ((a, a_type), (b, b_type)) = (field(a)?, field(b)?);
        if a_type.kind != b_type.kind {
            return Err(Error("join keys require a common scalar type".into()));
        }
        let (left, right) = (a.min(b), a.max(b));
        if left >= left_width || right < left_width {
            return Err(Error("expected a key from each join input".into()));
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
        Ok((equality, format!("{symbol}(${a}, ${b})")))
    }
}
