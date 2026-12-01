//! A window can order by a scalar that its input projection already computed.
use super::super::Projection;
use super::{Name, Program, ProjectValue, TypeId};
use crate::program::projected_row;
use feldera_sql_rel_model::{
    expression_objects::ObjectKind,
    expressions::ExprId,
    literals::LiteralValue,
    operators::{NOW_KEY, OperatorObject, OperatorObjectId},
    relation_properties::{Properties, WindowGroup},
};
use std::collections::{HashMap, HashSet};

#[derive(Hash, PartialEq, Eq)]
enum Scalar {
    Column(u32),
    Literal(LiteralValue),
    Call(OperatorObjectId, Vec<ExprId>),
}

/// A clock read is constant for a given input tick. These builtins are
/// deterministic for fixed typed operands.
fn stable_call(key: &str) -> bool {
    matches!(
        key,
        NOW_KEY
            | "SqlStdOperatorTable.CASE"
            | "SqlStdOperatorTable.CAST"
            | "SqlStdOperatorTable.COALESCE"
            | "SqlStdOperatorTable.EQUALS"
            | "SqlStdOperatorTable.NOT_EQUALS"
            | "SqlStdOperatorTable.LESS_THAN"
            | "SqlStdOperatorTable.LESS_THAN_OR_EQUAL"
            | "SqlStdOperatorTable.GREATER_THAN"
            | "SqlStdOperatorTable.GREATER_THAN_OR_EQUAL"
            | "SqlStdOperatorTable.AND"
            | "SqlStdOperatorTable.OR"
            | "SqlStdOperatorTable.NOT"
    )
}

fn stable_value(value: &ProjectValue) -> bool {
    use crate::program::graph::TableOperand;
    match value {
        ProjectValue::Call { key, arguments, .. } => {
            stable_call(key)
                && arguments.iter().all(|arg| match arg {
                    TableOperand::Computed(child) => stable_value(child),
                    TableOperand::Lambda { .. } => false,
                    _ => true,
                })
        }
        ProjectValue::Function { .. } | ProjectValue::Constant(_) => false,
        _ => true,
    }
}

/// Read an already computed sort key from the ranked row. If it is selected
/// under several names, its first SELECT occurrence supplies the SQL position.
pub(super) fn reuse_selected(
    inputs: &mut [ProjectValue],
    fields: &mut [(Name, TypeId)],
    columns: usize,
    outputs: &mut [Projection],
) {
    for (index, key) in inputs.iter_mut().enumerate().skip(columns) {
        if !stable_value(key) {
            continue;
        }
        let mut selected = false;
        for field in &mut *outputs {
            if super::filter::conjunction::same_value(key, &field.value) {
                if !selected {
                    fields[index].0 = field.name.clone();
                    *key = field.value.clone();
                    selected = true;
                }
                field.value = super::column(index, key.ty());
            }
        }
    }
}

/// Values in this projection share a row and a clock tick. Preserve the first
/// SQL position for repeated scalars. External calls keep their own evaluations.
#[derive(Default)]
struct ProjectionValues {
    visited: HashMap<ExprId, ExprId>,
    values: HashMap<(TypeId, Scalar), ExprId>,
}

impl ProjectionValues {
    fn intern(&mut self, program: &mut Program, id: ExprId) -> ExprId {
        if let Some(&value) = self.visited.get(&id) {
            return value;
        }
        let mut expression = program.expressions.expressions[id.0 as usize].clone();
        let mut changed = false;
        let key = match &mut expression.kind {
            ObjectKind::InputRef { object } => {
                Scalar::Column(program.table.objects[object.0 as usize].field)
            }
            ObjectKind::Literal { literal } => Scalar::Literal(literal.value.clone()),
            ObjectKind::Call {
                operator,
                arguments,
            } => {
                let function = program.expressions.operators[operator.0 as usize].object;
                let OperatorObject::Builtin { key, .. } =
                    &program.expressions.operator_objects[function.0 as usize]
                else {
                    return id;
                };
                if !stable_call(key) {
                    return id;
                }
                for arg in &mut *arguments {
                    let value = self.intern(program, *arg);
                    changed |= value != *arg;
                    *arg = value;
                }
                Scalar::Call(function, arguments.clone())
            }
            _ => return id,
        };
        let value = *self.values.entry((expression.ty, key)).or_insert_with(|| {
            if changed {
                let value = ExprId(program.expressions.expressions.len() as u32);
                program.expressions.expressions.push(expression);
                value
            } else {
                id
            }
        });
        self.visited.insert(id, value);
        value
    }
}

/// A key may read a plain column more than once. Keep an intervening projection
/// when inlining its columns could repeat a function call or a failing cast.
pub(super) fn can_merge(program: &Program, relation: u32, keys: &mut [ProjectValue]) -> bool {
    let relation = relation as usize;
    if !matches!(
        program.properties.relations[relation].fields,
        Properties::Project { .. }
    ) {
        return false;
    }
    let roots = &program.expressions.relation_uses[relation].roots;
    keys.iter_mut().all(|key| {
        let mut plain = true;
        key.visit_columns(&mut |col| {
            let root = roots[col.field as usize];
            plain &= matches!(
                program.expressions.expressions[root.0 as usize].kind,
                ObjectKind::InputRef { .. } | ObjectKind::Literal { .. }
            );
        });
        plain
    })
}

/// Narrow the computed-key projection to the columns needed for ranking and
/// the SELECT list. Keep unused computed values that might raise an error.
pub(super) fn narrow(
    program: &mut Program,
    project: u32,
    columns: usize,
    fields: &mut Vec<(Name, TypeId)>,
    group: &mut WindowGroup,
    outputs: &mut [Projection],
) -> bool {
    let mut reads: HashSet<_> = group
        .keys
        .iter()
        .copied()
        .chain(group.collation.iter().map(|sort| sort.field))
        .collect();
    for field in &mut *outputs {
        field.value.visit_columns(&mut |input| {
            reads.insert(input.field);
        });
    }

    let project = project as usize;
    let roots = std::mem::take(&mut program.expressions.relation_uses[project].roots);
    debug_assert_eq!(roots.len(), fields.len());
    let mut first_slot = HashMap::new();
    let mut values = ProjectionValues::default();
    let mut ordinals = vec![None; roots.len() + 1];
    let mut retained = Vec::with_capacity(roots.len());
    let mut changed = false;
    let original_fields = std::mem::take(fields);
    for (index, (root, field)) in roots.into_iter().zip(original_fields).enumerate() {
        if !reads.contains(&(index as u32))
            && matches!(
                program.expressions.expressions[root.0 as usize].kind,
                ObjectKind::InputRef { .. } | ObjectKind::Literal { .. }
            )
        {
            continue;
        }
        let shared = values.intern(program, root);
        changed |= shared != root;
        let slot = retained.len() as u32;
        let first = *first_slot.entry(shared).or_insert(slot);
        if index < columns || first == slot {
            fields.push(field);
            retained.push(shared);
            ordinals[index] = Some(slot);
        } else {
            ordinals[index] = Some(first);
        }
    }
    let width = retained.len();
    program.expressions.relation_uses[project].roots = retained;
    if width + 1 == ordinals.len() {
        return changed;
    }
    // The row number follows the input fields in the window's output.
    *ordinals.last_mut().unwrap() = Some(width as u32);
    let slot = |index: u32| ordinals[index as usize].expect("referenced window column");
    for key in &mut group.keys {
        *key = slot(*key);
    }
    group.keys.sort_unstable();
    group.keys.dedup();
    let mut seen = HashSet::new();
    group.collation.retain_mut(|sort| {
        sort.field = slot(sort.field);
        seen.insert(sort.field)
    });
    for field in outputs {
        field
            .value
            .visit_columns(&mut |input| input.field = slot(input.field));
    }
    program.producers.relations[project].row = projected_row(program, fields);
    let Properties::Project { expressions, .. } = &mut program.properties.relations[project].fields
    else {
        unreachable!("computed window keys are projection fields")
    };
    *expressions = width as u32;
    true
}
