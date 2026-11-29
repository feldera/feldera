//! Bind positional set operations. The SQL result takes its field names from
//! the left operand, even when an identity projection disappears from the plan.

pub(super) mod widen;

use super::{BoundQuery, DeclarationTokens, Failure, bind_select, derived, unsupported};
use crate::{Select, SetExpr, program::graph::append_set};
use feldera_sql_rel_model::{
    TypeId, TypeTable, ValidationLimits, catalog::Name, input_producers::SetKind, program::Program,
    types::TypeKind,
};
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

    /// UNION can return a NULL from any input, INTERSECT only from all inputs,
    /// and EXCEPT only from its left input. Field names also come from the left.
    fn merge_fields(
        self,
        types: &TypeTable,
        left: &mut [(Name, TypeId)],
        right: &[(Name, TypeId)],
    ) -> Result<(), Failure> {
        if left.len() != right.len() {
            return Err(unsupported("set operands have different widths"));
        }
        for ((_, lhs), (_, rhs)) in left.iter_mut().zip(right) {
            let a = &types.types[lhs.0 as usize];
            let b = &types.types[rhs.0 as usize];
            if a.kind != b.kind || a.origin != b.origin {
                return Err(unsupported("set inputs require column type coercion"));
            }
            match self.kind {
                SetKind::Union if b.nullable => *lhs = *rhs,
                SetKind::Intersect if !b.nullable => *lhs = *rhs,
                _ => {}
            }
        }
        Ok(())
    }

    fn append(
        self,
        program: &mut Program,
        inputs: Vec<u32>,
        fields: &[(Name, TypeId)],
    ) -> Result<u32, Failure> {
        // An identity projection can disappear, leaving the original input names
        // on the relation and the SQL aliases in the validated output schema.
        let first = program.producers.relations[inputs[0] as usize].row;
        let mut row = program.table.type_table.types[first.0 as usize].clone();
        let TypeKind::Row {
            fields: columns, ..
        } = &mut row.kind
        else {
            return Err(unsupported("set operand requires a row type"));
        };
        if columns.len() != fields.len() {
            return Err(unsupported(
                "set operand width differs from the validated row",
            ));
        }
        for (col, (_, ty)) in columns.iter_mut().zip(fields) {
            col.ty = *ty;
        }
        let row = crate::program::graph::insert_type(&mut program.table.type_table, row);
        append_set(program, self.kind.form(), self.all, row, inputs)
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
        SetExpr::Select(select) => bind_select(program, select, tokens, None),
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

    operands.push(left);
    operands.reverse();
    let casts = widen::infer(program, &operands);
    let mut bind_operand = |program: &mut Program, i: usize, expr: &SetExpr| match &casts {
        Some(arms) => bind_select(
            program,
            expr.as_select().expect("table SELECT"),
            tokens,
            Some(&arms[i]),
        ),
        None => bind(program, expr, tokens, names, depth),
    };
    let mut result = bind_operand(program, 0, operands[0])?;
    let mut inputs = vec![result.relation];
    let keyword = operation.kind.keyword();
    let quantifier = if operation.all { " ALL" } else { "" };
    let separator = format!("\n{keyword}{quantifier}\n");
    for (i, operand) in operands.into_iter().enumerate().skip(1) {
        let right = bind_operand(program, i, operand)?;
        operation.merge_fields(&program.table.type_table, &mut result.fields, &right.fields)?;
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
    result.relation = operation.append(program, inputs, &result.fields)?;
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
    let mut fields = first.fields;
    let keyword = op.kind.keyword();
    let separator = format!("\n{keyword}{}\n", if op.all { " ALL" } else { "" });
    let mut rows = vec![first.rows.into_literals()?];
    let mut indices = vec![0];
    for select in selects {
        let right = derived::prepare(program, select, tokens, names)?;
        op.merge_fields(&program.table.type_table, &mut fields, &right.fields)?;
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
        op.append(program, inputs, &fields)?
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
