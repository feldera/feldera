//! Bind positional set operations. The SQL result takes its field names from
//! the left operand, even when an identity projection disappears from the plan.

mod scans;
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
        mut inputs: Vec<u32>,
        fields: &[(Name, TypeId)],
    ) -> Result<u32, Failure> {
        if self.kind == SetKind::Except && self.all && inputs.len() > 2 {
            // (A EXCEPT ALL B) EXCEPT ALL C subtracts the bag union of B and C.
            let mut rights = inputs.drain(1..);
            let mut combined = rights.next().expect("two or more right inputs");
            for right in rights {
                combined = append_union_pair(program, combined, right)?;
            }
            inputs.push(combined);
        }
        let first = program.producers.relations[inputs[0] as usize].row;
        let row = output_row(program, first, fields)?;
        append_set(program, self.kind.form(), self.all, row, inputs)
    }
}

fn append_union_pair(program: &mut Program, left: u32, right: u32) -> Result<u32, Failure> {
    let types = &mut program.table.type_table;
    let mut row = types.types[program.producers.relations[left as usize].row.0 as usize].clone();
    let other = &types.types[program.producers.relations[right as usize].row.0 as usize];
    let (TypeKind::Row { fields, .. }, TypeKind::Row { fields: rhs, .. }) =
        (&mut row.kind, &other.kind)
    else {
        return Err(unsupported("set operand requires a row type"));
    };
    for (field, right) in fields.iter_mut().zip(rhs) {
        if types.types[right.ty.0 as usize].nullable {
            field.ty = right.ty;
        }
    }
    let row = crate::program::graph::insert_type(types, row);
    append_set(program, SetKind::Union.form(), true, row, vec![left, right])
}

/// The first physical relation supplies field names even if SQL validation
/// retained aliases from a projection that the optimizer removed.
fn output_row(
    program: &mut Program,
    first: TypeId,
    fields: &[(Name, TypeId)],
) -> Result<TypeId, Failure> {
    let types = &mut program.table.type_table;
    let mut row = types.types[first.0 as usize].clone();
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
    for (column, (_, ty)) in columns.iter_mut().zip(fields) {
        column.ty = *ty;
    }
    Ok(crate::program::graph::insert_type(types, row))
}

pub(in crate::program) fn bind(
    program: &mut Program,
    body: &SetExpr,
    tokens: &DeclarationTokens<'_>,
    names: &mut super::QueryContext,
    depth: usize,
    in_set: bool,
) -> Result<BoundQuery, Failure> {
    if depth >= ValidationLimits::default().depth {
        return Err(unsupported("set expression exceeds the validation depth"));
    }
    match body {
        SetExpr::Select(select) if super::join::is_join(select) => {
            super::join::bind(program, select, tokens, names, depth + 1)
        }
        SetExpr::Select(select) if super::subquery::has_query_input(select) => {
            super::subquery::bind_derived(program, select, tokens, names, depth + 1)
        }
        SetExpr::Select(select) if derived::has_derived_input(select) => {
            if in_set {
                return Err(unsupported(
                    "mixed literal and nonliteral set operands require relational simplification",
                ));
            }
            derived::prepare(program, select, tokens, names)?.append(program)
        }
        SetExpr::Select(select) => bind_select(program, select, tokens, None, names, depth),
        SetExpr::SetOperation {
            op, set_quantifier, ..
        } => {
            let operation = SetOperation::from_ast(*op, *set_quantifier)?;
            bind_set(program, operation, body, tokens, names, depth + 1, in_set)
        }
        _ => Err(unsupported("expected SELECT or a positional set operation")),
    }
}

fn bind_set(
    program: &mut Program,
    operation: SetOperation,
    body: &SetExpr,
    tokens: &DeclarationTokens<'_>,
    names: &mut super::QueryContext,
    depth: usize,
    in_set: bool,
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
    let values_select = |expr: &SetExpr| {
        expr.as_select().is_some_and(|select| {
            derived::has_derived_input(select)
                && !super::subquery::has_query_input(select)
                && !super::join::is_join(select)
        })
    };
    if values_select(left) && operands.iter().all(|operand| values_select(operand)) {
        if in_set {
            return Err(unsupported(
                "nested sets over VALUES require relational simplification",
            ));
        }
        let merged = operands.len() > 1;
        let selects = std::iter::once(left)
            .chain(operands.into_iter().rev())
            .map(|expr| expr.as_select().expect("VALUES select"));
        return literal_set(program, operation, selects, merged, tokens, names);
    }
    let first_scan = program.catalog.tables.len();

    operands.push(left);
    operands.reverse();
    if program.context.options.language.optimization_level < 2
        && operands.iter().any(|operand| {
            operand
                .as_select()
                .is_some_and(|select| !super::supports_unoptimized_select(select))
        })
    {
        return Err(unsupported("unreduced set operand with a join or subquery"));
    }
    let casts = widen::infer(program, &operands);
    let mut bind_operand = |program: &mut Program, i: usize, expr: &SetExpr| match &casts {
        Some(arms) => bind_select(
            program,
            expr.as_select().expect("table SELECT"),
            tokens,
            Some(&arms[i]),
            names,
            depth,
        ),
        None => bind(program, expr, tokens, names, depth, true),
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
    let repeated_source = program.catalog.tables[first_scan..]
        .iter()
        .any(|table| !sources.insert(table.schema));

    result.projection_history = Default::default();
    result.kind = keyword;
    result.relation = if repeated_source && !independent_projections(program, operation, &inputs) {
        scans::append(program, operation, inputs, &result.fields, names)?
    } else {
        operation.append(program, inputs, &result.fields)?
    };
    Ok(result)
}

/// A binary ALL operation retains both projected branches, even when
/// their column lists are identical. Scan roots and merged chains can
/// instead share producers, which changes their S1 and S2 identity.
fn independent_projections(program: &Program, operation: SetOperation, inputs: &[u32]) -> bool {
    use feldera_sql_rel_model::input_producers::RelationForm;
    operation.all
        && inputs.len() == 2
        && inputs.iter().all(|&id| {
            let relations = &program.producers.relations;
            let project = &relations[id as usize];
            if project.form != RelationForm::LogicalProject {
                return false;
            }
            let [input] = project.inputs.as_slice() else {
                return false;
            };
            let input = &relations[*input as usize];
            match (input.form, input.inputs.as_slice()) {
                (RelationForm::LogicalTableScan, []) => true,
                (RelationForm::LogicalFilter, [child]) => {
                    relations[*child as usize].form == RelationForm::LogicalTableScan
                }
                _ => false,
            }
        })
}

/// Equal literal inputs share one relation. A DISTINCT operation on that
/// relation can discard the set operator, or group if it contains duplicates.
fn literal_set<'a>(
    program: &mut Program,
    op: SetOperation,
    mut selects: impl Iterator<Item = &'a Select>,
    merged: bool,
    tokens: &DeclarationTokens<'_>,
    names: &mut super::QueryContext,
) -> Result<BoundQuery, Failure> {
    // Merging nested set operations interns their subtrees, including
    // projects. A binary ALL operation preserves distinct project instances.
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
            if let Some(index) = rows
                .iter()
                .position(|left| left.same_set_operand(&right_rows, !op.all || merged))
            {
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
    let relation = append_literal_set(program, op, rows, indices, &fields, merged)?;
    Ok(BoundQuery {
        projection_history: Default::default(),
        kind: keyword,
        fields,
        warnings: Vec::new(),
        relation,
        text,
    })
}

fn append_literal_set(
    program: &mut Program,
    op: SetOperation,
    mut rows: Vec<crate::program::values::LiteralRows>,
    mut indices: Vec<usize>,
    fields: &[(Name, TypeId)],
    merged: bool,
) -> Result<u32, Failure> {
    use crate::program::graph::{append_aggregate_on, append_values};
    if !op.all && rows.len() == 1 {
        let left = rows.pop().expect("common VALUES input");
        let row = left.output_row();
        if op.kind == SetKind::Except {
            return append_values(program, row, 0, Vec::new());
        }
        if left.unique() {
            return left.append(program);
        }
        let input = left.append(program)?;
        let keys = (0..fields.len() as u32).collect();
        return Ok(append_aggregate_on(
            program,
            input,
            row,
            row,
            keys,
            Vec::new(),
        ));
    }
    if !op.all && rows.len() != indices.len() {
        if op.kind == SetKind::Except && indices[1..].contains(&0) {
            rows[0].clear();
        }
        if op.kind == SetKind::Union && program.context.options.language.optimization_level >= 2 {
            let row = output_row(program, rows[0].row, fields)?;
            return crate::program::values::LiteralRows::append_distinct_union(program, row, &rows);
        }
        // rows is already in order of first occurrence.
        indices = (0..rows.len()).collect();
    }
    let shared_inputs: Vec<_> = rows
        .iter()
        .enumerate()
        .map(|(i, operand)| {
            rows[..i]
                .iter()
                .position(|previous| operand.shares_values_with(previous, merged))
        })
        .collect();
    let mut sources = Vec::new();
    let mut relations = Vec::new();
    for (operand, shared) in rows.into_iter().zip(shared_inputs) {
        let (source, root) = operand.append_with_input(program, shared.map(|i| sources[i]))?;
        sources.push(source);
        relations.push(root);
    }
    let inputs = indices.into_iter().map(|i| relations[i]).collect();
    op.append(program, inputs, fields)
}
