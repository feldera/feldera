//! Bind positional set operations. The SQL result takes its field names from
//! the left operand, even when an identity projection disappears from the plan.

use super::{BoundQuery, DeclarationTokens, Failure, bind_select, derived, unsupported};
use crate::{Select, SetExpr, program::graph::append_set};
use feldera_sql_rel_model::{ValidationLimits, input_producers::SetKind, program::Program};
use sqlparser_064::ast::{SetOperator, SetQuantifier};
use std::collections::HashSet;

#[derive(Clone, Copy, Eq, PartialEq)]
struct SetOperation {
    kind: SetKind,
    all: bool,
}

impl SetOperation {
    fn from_ast(op: SetOperator, quantifier: SetQuantifier) -> Result<Self, Failure> {
        let kind = match op {
            SetOperator::Union => SetKind::Union,
            SetOperator::Except | SetOperator::Minus => SetKind::Except,
            SetOperator::Intersect => SetKind::Intersect,
        };
        let all = match quantifier {
            SetQuantifier::All => true,
            SetQuantifier::None | SetQuantifier::Distinct => false,
            _ => return Err(unsupported("expected a positional set operation")),
        };
        Ok(Self { kind, all })
    }
}

pub(in crate::program) fn bind(
    program: &mut Program,
    body: &SetExpr,
    tokens: &DeclarationTokens<'_>,
    names: &mut super::QueryNames,
    depth: usize,
) -> Result<BoundQuery, Failure> {
    if depth >= ValidationLimits::default().depth {
        return Err(unsupported("set expression exceeds the validation depth"));
    }
    match body {
        SetExpr::Select(select) if derived::has_derived_input(select) => {
            if depth != 0 {
                return Err(unsupported(
                    "mixed literal and nonliteral set operands require relational simplification",
                ));
            }
            derived::prepare(program, select, tokens, names)?.append(program)
        }
        SetExpr::Select(select) => bind_select(program, select, tokens),
        SetExpr::SetOperation {
            op, set_quantifier, ..
        } => {
            let operation = SetOperation::from_ast(*op, *set_quantifier)?;
            bind_set(program, operation, body, tokens, names, depth + 1)
        }
        _ => Err(unsupported("expected SELECT or a positional set operation")),
    }
}

fn bind_set(
    program: &mut Program,
    operation: SetOperation,
    body: &SetExpr,
    tokens: &DeclarationTokens<'_>,
    names: &mut super::QueryNames,
    depth: usize,
) -> Result<BoundQuery, Failure> {
    // Calcite combines a left-associated chain of identical operations into
    // one n-ary relation. EXCEPT preserves the order of the right inputs.
    let mut operands = Vec::new();
    let mut left = body;
    while let SetExpr::SetOperation {
        op,
        set_quantifier,
        left: child,
        right,
    } = left
    {
        if SetOperation::from_ast(*op, *set_quantifier)? != operation {
            break;
        }
        operands.push(right.as_ref());
        left = child;
    }
    let values_select = |expr: &SetExpr| expr.as_select().is_some_and(derived::has_derived_input);
    if values_select(left) && operands.iter().all(|operand| values_select(operand)) {
        if depth != 1 {
            return Err(unsupported(
                "nested sets over VALUES require relational simplification",
            ));
        }
        let selects = std::iter::once(left)
            .chain(operands.into_iter().rev())
            .map(|expr| expr.as_select().expect("VALUES select"));
        return literal_set(program, operation, selects, tokens, names);
    }
    let first_scan = program.catalog.tables.len();

    let mut result = bind(program, left, tokens, names, depth)?;
    let mut inputs = vec![result.relation];
    let keyword = operation.kind.keyword();
    let quantifier = if operation.all { " ALL" } else { "" };
    let separator = format!("\n{keyword}{quantifier}\n");
    for operand in operands.into_iter().rev() {
        let right = bind(program, operand, tokens, names, depth)?;
        if !result
            .fields
            .iter()
            .map(|f| f.1)
            .eq(right.fields.iter().map(|f| f.1))
        {
            return Err(unsupported("set inputs require column type coercion"));
        }
        inputs.push(right.relation);
        result.warnings.extend(right.warnings);
        result.text.pretty.push_str(&separator);
        result.text.pretty.push_str(&right.text.pretty);
        result.text.diagnostic.push_str(&separator);
        result.text.diagnostic.push_str(&right.text.diagnostic);
    }
    let mut sources = HashSet::new();
    if program.catalog.tables[first_scan..]
        .iter()
        .any(|table| !sources.insert(table.schema))
    {
        return Err(unsupported(
            "set operation over a repeated source requires relational simplification",
        ));
    }

    result.rewritten_project = false;
    result.kind = keyword;
    result.relation = append_set(program, operation.kind.form(), operation.all, inputs)?;
    Ok(result)
}

/// Equal literal inputs share one relation. A DISTINCT operation on that
/// relation can discard the set operator, or group if it contains duplicates.
fn literal_set<'a>(
    program: &mut Program,
    op: SetOperation,
    mut selects: impl Iterator<Item = &'a Select>,
    tokens: &DeclarationTokens<'_>,
    names: &mut super::QueryNames,
) -> Result<BoundQuery, Failure> {
    use crate::program::graph::{append_aggregate, append_values};
    let first = derived::prepare(
        program,
        selects.next().expect("left set operand"),
        tokens,
        names,
    )?;
    let mut text = first.text;
    let fields = first.fields;
    let keyword = op.kind.keyword();
    let separator = format!("\n{keyword}{}\n", if op.all { " ALL" } else { "" });
    let mut rows = vec![first.rows.into_literals()?];
    let mut indices = vec![0];
    for select in selects {
        let right = derived::prepare(program, select, tokens, names)?;
        if !fields
            .iter()
            .map(|f| f.1)
            .eq(right.fields.iter().map(|f| f.1))
        {
            return Err(unsupported("set inputs require column type coercion"));
        }
        let right_rows = right.rows.into_literals()?;
        indices.push(
            if let Some(index) = rows.iter().position(|left| left.same_rows(&right_rows)) {
                index
            } else {
                rows.push(right_rows);
                rows.len() - 1
            },
        );
        text.pretty.push_str(&separator);
        text.pretty.push_str(&right.text.pretty);
        text.diagnostic.push_str(&separator);
        text.diagnostic.push_str(&right.text.diagnostic);
    }
    let relation = if !op.all && rows.len() != indices.len() {
        if indices.len() != 2 {
            return Err(unsupported(
                "DISTINCT set chain over a repeated VALUES input",
            ));
        }
        let left = rows.pop().expect("common VALUES input");
        let row = left.row;
        if op.kind == SetKind::Except {
            append_values(program, row, 0, Vec::new())?
        } else if left.unique() {
            left.append(program)?
        } else {
            let keys = (0..fields.len() as u32).collect();
            let aggregate = append_aggregate(program, row, row, keys, Vec::new());
            left.append(program)?;
            aggregate
        }
    } else {
        let relations = rows
            .into_iter()
            .map(|rows| rows.append(program))
            .collect::<Result<Vec<_>, _>>()?;
        let inputs = indices.into_iter().map(|i| relations[i]).collect();
        append_set(program, op.kind.form(), op.all, inputs)?
    };
    Ok(BoundQuery {
        rewritten_project: false,
        kind: keyword,
        fields,
        warnings: Vec::new(),
        relation,
        text,
    })
}
