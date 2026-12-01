//! Simplify a CASE under SQL's three-valued logic. Only TRUE selects an arm.
use super::super::{
    constants::as_output,
    filter::conjunction::{literal, same_value},
};
use super::{
    Branch, Failure, ObjectPosition, ProjectValue, TypeId, TypeKind, TypeTable, call, case_call,
    filter, graph, unsupported,
};
use feldera_sql_rel_model::literals::LiteralValue;
use feldera_sql_rel_model::{ValidationLimits, operators::BooleanConnective};

fn boolean(value: &ProjectValue) -> Option<bool> {
    match value {
        ProjectValue::Literal {
            value: LiteralValue::Boolean { value },
            ..
        } => Some(*value),
        _ => None,
    }
}

fn combined_position(values: &[ProjectValue]) -> ObjectPosition {
    let mut span = ObjectPosition::Absent {};
    for value in values {
        if let ProjectValue::Call {
            position: source @ ObjectPosition::Present { position, .. },
            ..
        } = value
        {
            match &mut span {
                ObjectPosition::Absent {} => span = source.clone(),
                ObjectPosition::Present {
                    position: total,
                    internal,
                } if total != position => {
                    total.cover(position);
                    *internal = None;
                }
                _ => (),
            }
        }
    }
    span
}

fn connective(
    types: &mut TypeTable,
    op: BooleanConnective,
    terms: Vec<ProjectValue>,
) -> ProjectValue {
    let identity = op == BooleanConnective::And;
    let mut kept = Vec::new();
    for term in terms {
        match boolean(&term) {
            Some(b) if b != identity => return term,
            Some(_) => (),
            None if !kept.iter().any(|v| same_value(v, &term)) => kept.push(term),
            None => (),
        }
    }
    match kept.len() {
        0 => literal(types, identity),
        1 => kept.pop().unwrap(),
        _ => {
            let nullable = kept.iter().any(|v| types.types[v.ty().0 as usize].nullable);
            let ty = graph::insert_type(types, filter::boolean(nullable));
            let pos = combined_position(&kept);
            call(op.key(), kept, ty, &pos)
        }
    }
}

pub(in crate::program::table) fn truth_test(
    types: &mut TypeTable,
    value: ProjectValue,
    positive: bool,
) -> ProjectValue {
    let nullable = types.types[value.ty().0 as usize].nullable;
    let key = match (nullable, positive) {
        (false, true) => return value,
        (false, false) => {
            let position = combined_position(std::slice::from_ref(&value));
            return filter::comparison::negate(value, position, true);
        }
        (true, true) => "SqlStdOperatorTable.IS_TRUE",
        (true, false) => "SqlStdOperatorTable.IS_NOT_TRUE",
    };
    let position = combined_position(std::slice::from_ref(&value));
    let ty = graph::insert_type(types, filter::boolean(false));
    call(key, [value], ty, &position)
}

fn when_condition(types: &mut TypeTable, mut condition: ProjectValue) -> ProjectValue {
    if let ProjectValue::Call {
        key,
        arguments,
        position,
        ..
    } = &mut condition
    {
        match (*key, arguments.as_slice()) {
            ("SqlStdOperatorTable.IS_TRUE" | "SqlStdOperatorTable.IS_FALSE", [arg]) => {
                let operand = as_output(arg, arg.ty());
                return if *key == "SqlStdOperatorTable.IS_TRUE" {
                    operand
                } else {
                    call(
                        "SqlStdOperatorTable.NOT",
                        [operand],
                        arg.ty(),
                        &ObjectPosition::Absent {},
                    )
                };
            }
            ("SqlStdOperatorTable.AND" | "SqlStdOperatorTable.OR", _) => {
                let terms = arguments
                    .iter()
                    .map(|arg| as_output(arg, arg.ty()))
                    .collect::<Vec<_>>();
                *position = combined_position(&terms);
            }
            _ => (),
        }
    }
    if matches!(condition, ProjectValue::Null(_)) {
        literal(types, false)
    } else {
        condition
    }
}

fn boolean_case(
    types: &mut TypeTable,
    branches: Vec<Branch<ProjectValue>>,
    default: ProjectValue,
) -> ProjectValue {
    // Each term selects its own arm and excludes every earlier WHEN.
    let mut previous = Vec::with_capacity(branches.len());
    let mut terms = Vec::with_capacity(branches.len() + 1);
    for Branch { condition, arm } in branches {
        let mut factors = vec![truth_test(types, condition.clone(), true), arm];
        factors.extend(previous.iter().cloned());
        terms.push(connective(types, BooleanConnective::And, factors));
        previous.push(truth_test(types, condition, false));
    }
    previous.insert(0, default);
    terms.push(connective(types, BooleanConnective::And, previous));
    connective(types, BooleanConnective::Or, terms)
}

pub(super) fn case(
    types: &mut TypeTable,
    branches: Vec<Branch<ProjectValue>>,
    mut default: ProjectValue,
    result: TypeId,
    position: &ObjectPosition,
) -> Result<ProjectValue, Failure> {
    let mut kept: Vec<Branch<ProjectValue>> = Vec::with_capacity(branches.len());
    for Branch { condition, arm } in branches {
        let condition = when_condition(types, condition);
        match boolean(&condition) {
            Some(false) => continue,
            Some(true) => {
                default = arm;
                break;
            }
            None => (),
        }
        if let Some(last) = kept.last_mut()
            && same_value(&last.arm, &arm)
        {
            let mut conditions = match &last.condition {
                ProjectValue::Call {
                    key: "SqlStdOperatorTable.OR",
                    arguments,
                    ..
                } => arguments
                    .iter()
                    .map(|arg| as_output(arg, arg.ty()))
                    .collect(),
                other => vec![other.clone()],
            };
            conditions.push(condition);
            last.condition = connective(types, BooleanConnective::Or, conditions);
        } else {
            kept.push(Branch { condition, arm });
        }
    }
    while kept.last().is_some_and(|b| same_value(&b.arm, &default)) {
        kept.pop();
    }
    if kept.is_empty() {
        if matches!(types.types[result.0 as usize].kind, TypeKind::Array { .. })
            && let Some(array) =
                super::super::array_constructor::fold_integer_cast(types, &default, result)
        {
            return Ok(array);
        }
        default.simplify_literal_casts();
        return Ok(as_output(&default.into(), result));
    }
    if matches!(types.types[result.0 as usize].kind, TypeKind::Boolean {}) {
        // Expanding a Boolean CASE duplicates its predicates and can change the
        // evaluation order. Keep the conditional when an arm can raise an error.
        let simple = |v: &ProjectValue| {
            matches!(
                v,
                ProjectValue::Column(_) | ProjectValue::Null(_) | ProjectValue::Literal { .. }
            )
        };
        if simple(&default)
            && kept
                .iter()
                .all(|b| simple(&b.arm) && safe_to_repeat(&b.condition))
        {
            if kept.len() > ValidationLimits::default().depth {
                return Err(unsupported(
                    "Boolean CASE exceeds the expression nesting limit",
                ));
            }
            let value = boolean_case(types, kept, default);
            return Ok(as_output(&value.into(), result));
        }
    }
    Ok(case_call(kept, default, result, position))
}

fn safe_to_repeat(value: &ProjectValue) -> bool {
    use crate::program::graph::TableOperand;
    match value {
        ProjectValue::Call { key, arguments, .. } => {
            matches!(
                *key,
                "SqlStdOperatorTable.IS_TRUE"
                    | "SqlStdOperatorTable.IS_FALSE"
                    | "SqlStdOperatorTable.IS_NOT_TRUE"
                    | "SqlStdOperatorTable.IS_NOT_FALSE"
                    | "SqlStdOperatorTable.IS_NULL"
                    | "SqlStdOperatorTable.IS_NOT_NULL"
                    | "SqlStdOperatorTable.AND"
                    | "SqlStdOperatorTable.OR"
                    | "SqlStdOperatorTable.NOT"
                    | "SqlStdOperatorTable.EQUALS"
                    | "SqlStdOperatorTable.NOT_EQUALS"
                    | "SqlStdOperatorTable.LESS_THAN"
                    | "SqlStdOperatorTable.LESS_THAN_OR_EQUAL"
                    | "SqlStdOperatorTable.GREATER_THAN"
                    | "SqlStdOperatorTable.GREATER_THAN_OR_EQUAL"
            ) && arguments.iter().all(|a| match a {
                TableOperand::Computed(v) => safe_to_repeat(v),
                _ => true,
            })
        }
        ProjectValue::Constant(_) => false,
        _ => true,
    }
}
