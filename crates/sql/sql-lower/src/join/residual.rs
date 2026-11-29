//! Predicates that decide whether a candidate pair matches. A one-sided test
//! can filter the matching input, provided the outer branch still sees every
//! original row. A two-sided test must run on the joined row.
use super::{predicate::call, Error};
use crate::{
    closure::{edge, located, RowParameter},
    projection::Computed,
    source_table::Ids,
};
use feldera_sql_ir::{BinaryOp, CircuitEditor, NodeId, OperatorKind};
use feldera_sql_rel_model::{
    expression_objects::ObjectKind, expressions::ExprId, program::Program,
};
use serde_json::Value;
use std::collections::{BTreeSet, HashSet};

pub(super) fn field(program: &Program, id: ExprId) -> Option<usize> {
    match program.expressions.expressions[id.0 as usize].kind {
        ObjectKind::InputRef { object } => {
            Some(program.table.objects[object.0 as usize].field as usize)
        }
        _ => None,
    }
}

fn referenced_columns(program: &Program, id: ExprId) -> BTreeSet<usize> {
    let mut columns = BTreeSet::new();
    let mut seen = HashSet::new();
    let mut pending = vec![id];
    while let Some(id) = pending.pop() {
        if !seen.insert(id.0) {
            continue;
        }
        if let Some(column) = field(program, id) {
            columns.insert(column);
        } else if let ObjectKind::Call { arguments, .. } =
            &program.expressions.expressions[id.0 as usize].kind
        {
            pending.extend(arguments);
        }
    }
    columns
}

pub(super) struct Test {
    expression: Computed,
    columns: BTreeSet<usize>,
}

#[derive(Clone, Copy, PartialEq, Eq)]
pub(super) enum Scope {
    Left,
    Right,
    Pair,
}

impl Test {
    pub(super) fn read(
        program: &Program,
        id: ExprId,
        left_width: usize,
        column: &impl Fn(usize) -> Result<String, Error>,
        after_conjunct: bool,
    ) -> Result<(Self, Scope, String, String), Error> {
        let (key, args) = call(program, id)?;
        let expr = &program.expressions.expressions[id.0 as usize];
        if !matches!(
            program.table.type_table.types[expr.ty.0 as usize].kind,
            feldera_sql_rel_model::types::TypeKind::Boolean {}
        ) {
            return Err(Error("join condition requires BOOLEAN".into()));
        }
        let expression = Computed::resolve(program, id)?;
        let columns = referenced_columns(program, id);
        let scope = match (columns.first(), columns.last()) {
            (Some(_), Some(&max)) if max < left_width => Scope::Left,
            (Some(&min), _) if min >= left_width => Scope::Right,
            _ => Scope::Pair,
        };
        let sql = match (crate::integer::comparison(key), args) {
            (Some((symbol, _)), &[a, b])
                if let (Some(right), Some(left)) = (field(program, a), field(program, b))
                    && right >= left_width
                    && left < left_width =>
            {
                let reversed = match symbol {
                    "<" => ">",
                    "<=" => ">=",
                    ">" => "<",
                    ">=" => "<=",
                    _ => symbol,
                };
                format!("{} {reversed} {}", column(left)?, column(right)?)
            }
            _ => expression.sql(&|i, _| column(i))?,
        };
        let sql = if after_conjunct
            && key == "SqlStdOperatorTable.SEARCH"
            && expression.precedence() == 0
        {
            format!("({sql})")
        } else {
            sql
        };
        let digest = expression.digest();
        Ok((
            Self {
                expression,
                columns,
            },
            scope,
            digest,
            sql,
        ))
    }
}

#[derive(Default)]
pub(super) struct Tests {
    pub(super) left: Vec<Test>,
    pub(super) right: Vec<Test>,
    pub(super) pair: Vec<Test>,
}

impl Tests {
    pub(super) fn add(&mut self, scope: Scope, test: Test) {
        match scope {
            Scope::Left => &mut self.left,
            Scope::Right => &mut self.right,
            Scope::Pair => &mut self.pair,
        }
        .push(test);
    }

    pub(super) fn extra_keys(&self, side: usize, left_width: usize) -> Vec<usize> {
        let local = |tests: &[Test], offset: usize| {
            tests
                .iter()
                .flat_map(|test| test.columns.iter().copied())
                .map(|i| i - offset)
                .collect::<BTreeSet<_>>()
        };
        let mut keys: Vec<_> = self
            .pair
            .iter()
            .flat_map(|test| test.columns.iter().copied())
            .filter(|&i| usize::from(i >= left_width) == side)
            .map(|i| if side == 0 { i } else { i - left_width })
            .collect::<BTreeSet<_>>()
            .into_iter()
            .collect();
        // The reference compiler appends each input filter's local field-use
        // map, in input order, after the fields read by the pair predicate.
        keys.extend(local(&self.left, 0));
        keys.extend(local(&self.right, left_width));
        keys
    }
}

pub(super) fn filter(
    edit: &mut CircuitEditor,
    ids: &mut Ids,
    source: NodeId,
    tests: &[Test],
    offset: usize,
    position: Option<&Value>,
    next: &mut u64,
) -> Result<NodeId, Error> {
    let output = edit.node(source)?.edge("outputType")?;
    let row = edit.type_id(edit.node(output)?.edge("elementType")?)?;
    let reference = edit.reference_type(row)?;
    let path = edit.variable(reference, next)?;
    let mut parameter = RowParameter::borrowed(edit, path, offset)?;
    ids.continue_inner_ids(edit.circuit());
    let bodies = tests
        .iter()
        .map(|test| test.expression.lower(ids, &mut parameter))
        .collect::<Result<Vec<_>, _>>()?;
    let mut values = edit.import_expressions(bodies)?.into_iter();
    let mut value = values.next().expect("nonempty predicate group");
    for rhs in values {
        let nullable = edit.nullable(edit.expression_type(value)?)?
            || edit.nullable(edit.expression_type(rhs)?)?;
        let ty = edit.bool_type(value.into(), nullable)?;
        let site = if let Some(position) = position {
            located(edit, value, position)?
        } else {
            value
        };
        value = edit.binary_expression(site.into(), ty, BinaryOp::And, value, rhs)?;
    }
    let body = edit.wrap_bool_if_needed(value)?;
    let mut function = edit.closure_from_variables(body, &[path])?;
    if let Some(position) = position {
        function = located(edit, function, position)?;
    }
    Ok(edit.append_operator(
        edit.circuit().root_id(),
        source,
        OperatorKind::Filter,
        &[super::operators::port(source)],
        [("function", edge(function)), ("outputType", edge(output))],
    )?)
}
