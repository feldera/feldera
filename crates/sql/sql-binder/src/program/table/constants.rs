//! Propagate known column values across filters and grouping keys. A projection
//! keeps its declared type even when substitution proves its value non-null.

mod cast;
mod decimal;
mod interval;

use super::{ProjectInput, ProjectValue, Projection, TableOperand, TypeId, filter};
use crate::program::graph::insert_type;
use feldera_sql_rel_model::{
    TypeTable,
    expression_objects::ObjectPosition,
    literals::LiteralValue,
    operators::{ArrayReduction, CollectionLength, StringSlice},
    types::{SqlType, TypeKind},
};

#[derive(Clone, PartialEq, Eq)]
pub(super) enum KnownValue {
    Null(TypeId),
    Integer {
        ty: TypeId,
        value: i64,
    },
    Literal {
        ty: TypeId,
        value: std::rc::Rc<LiteralValue>,
    },
}

pub(super) fn fixed_column(
    types: &mut TypeTable,
    predicate: Option<&filter::Predicate>,
) -> Option<(u32, KnownValue)> {
    let Some(filter::Predicate::Expression {
        value: ProjectValue::Call { key, arguments, .. },
        ..
    }) = predicate
    else {
        return None;
    };
    if *key == "SqlStdOperatorTable.IS_NULL" {
        let [TableOperand::Column(input)] = arguments.as_slice() else {
            return None;
        };
        return Some((input.field, KnownValue::Null(input.ty)));
    }
    if *key != "SqlStdOperatorTable.EQUALS" {
        return None;
    }
    if let [TableOperand::Column(column), TableOperand::Computed(value)]
    | [TableOperand::Computed(value), TableOperand::Column(column)] = arguments.as_slice()
        && let ProjectValue::Literal { ty, value } = value.as_ref()
        && types.types[ty.0 as usize].kind == types.types[column.ty.0 as usize].kind
    {
        return Some((
            column.field,
            KnownValue::Literal {
                ty: *ty,
                value: std::rc::Rc::new(value.clone()),
            },
        ));
    }
    let (left, ty, value) = match arguments.as_slice() {
        [column, TableOperand::Integer { ty, value }]
        | [TableOperand::Integer { ty, value }, column] => (column, ty, value),
        _ => return None,
    };
    let (column, literal_ty) = match left {
        TableOperand::Column(column) => (column, *ty),
        TableOperand::Computed(call) => {
            let ProjectValue::Call {
                key: "SqlStdOperatorTable.CAST",
                arguments,
                ..
            } = call.as_ref()
            else {
                return None;
            };
            let [TableOperand::Column(column)] = arguments.as_slice() else {
                return None;
            };
            let column_type = &types.types[column.ty.0 as usize];
            let TypeKind::Integer {
                width,
                signed: true,
            } = column_type.kind
            else {
                return None;
            };
            // Equality fixes the source column only if the widened value can
            // also be represented in the original column type.
            if !width.contains_signed(*value) {
                return None;
            }
            let ty = insert_type(
                types,
                SqlType {
                    nullable: false,
                    ..column_type.clone()
                },
            );
            (column, ty)
        }
        _ => return None,
    };
    Some((
        column.field,
        KnownValue::Integer {
            ty: literal_ty,
            value: *value,
        },
    ))
}

pub(super) fn apply_filtered_projection<'a>(
    program: &mut feldera_sql_rel_model::program::Program,
    projection: impl IntoIterator<Item = &'a mut ProjectValue>,
    predicate: Option<&filter::Predicate>,
) -> Vec<usize> {
    filtered_reductions(program, projection, predicate)
        .affected()
        .collect()
}

pub(super) fn filtered_reductions<'a>(
    program: &mut feldera_sql_rel_model::program::Program,
    projection: impl IntoIterator<Item = &'a mut ProjectValue>,
    predicate: Option<&filter::Predicate>,
) -> Changes {
    if program.context.options.language.optimization_level < 2 {
        return Changes::default();
    }
    let types = &mut program.table.type_table;
    let Some((field, literal)) = fixed_column(types, predicate) else {
        return Changes::default();
    };
    reduce(
        types,
        projection,
        |i| (i == field).then(|| literal.clone()),
        true,
    )
}

/// Rex evaluates the project expressions in a single batch. Substituting
/// filter or VALUES constants can expose another error after initial binding.
pub(super) fn reduce_after_filter(
    types: &mut TypeTable,
    fields: &mut [Projection],
    predicate: Option<&filter::Predicate>,
) -> Changes {
    for field in &mut *fields {
        field.evaluation_failed |= field.value.contains_empty_array_cast();
    }
    let fixed = fixed_column(types, predicate);
    if fixed.is_none() && !fields.iter().any(|f| f.evaluation_failed) {
        return Changes::default();
    }
    reduce_projection(types, fields, |i| {
        fixed
            .as_ref()
            .and_then(|(field, value)| (i == *field).then(|| value.clone()))
    })
}

pub(super) fn reduce_projection(
    types: &mut TypeTable,
    fields: &mut [Projection],
    known: impl Fn(u32) -> Option<KnownValue>,
) -> Changes {
    let already_failed = fields.iter().any(|f| f.evaluation_failed);
    let mut deferred = Vec::new();
    if already_failed {
        for (index, field) in fields.iter_mut().enumerate() {
            if let Some(result) = restore_executor_input(types, field) {
                deferred.push((index, result));
            }
        }
    }
    let mut changes = reduce(
        types,
        fields.iter_mut().map(|f| &mut f.value),
        &known,
        !already_failed,
    );
    for i in changes.affected() {
        fields[i].reduced = true;
    }
    if changes.failed && !already_failed {
        for (index, field) in fields.iter_mut().enumerate() {
            if let Some(result) = restore_executor_input(types, field) {
                deferred.push((index, result));
                let replacements = reduce(types, [&mut field.value], &known, false);
                field.reduced = replacements.affected().next().is_some();
            }
        }
    }
    changes.after_evaluation.extend(deferred);
    changes.failed |= already_failed;
    changes
}

fn restore_executor_input(types: &TypeTable, field: &mut Projection) -> Option<ProjectValue> {
    let original = field.before_evaluation.take()?;
    if let ProjectValue::Call { key, arguments, .. } = &original
        && crate::program::null_test::NullTest::from_key(key).is_some()
        && let [arg] = arguments.as_slice()
        && (!matches!(arg, TableOperand::Computed(_)) || !types.types[arg.ty().0 as usize].nullable)
    {
        // A null test on a literal or a required, successfully reduced
        // operand can be decided without the batch's computed value.
        return None;
    }
    field.reduced = false;
    Some(std::mem::replace(&mut field.value, original))
}

/// Evaluate a nested operand with known column values. Keep its original
/// expression until the surrounding projection has finished reducing.
fn reduced_operand(
    types: &mut TypeTable,
    value: &mut ProjectValue,
    known: &dyn Fn(u32) -> Option<KnownValue>,
) -> (Changes, Option<KnownValue>) {
    let mut changes = reduce(types, [&mut *value], known, true);
    let constant = KnownValue::from_project(value);
    if let Some((_, original)) = changes.before_evaluation.pop() {
        *value = original;
    }
    (changes, constant)
}

impl KnownValue {
    /// Recover an integer or SQL NULL from a previously bound projection.
    /// A cast that only changes nullability preserves the integer's value.
    pub(super) fn from_root(
        program: &feldera_sql_rel_model::program::Program,
        root: feldera_sql_rel_model::expressions::ExprId,
    ) -> Option<Self> {
        use feldera_sql_rel_model::{expression_objects::ObjectKind, operators::OperatorObject};
        let graph = &program.expressions;
        let types = &program.table.type_table.types;
        let mut expr = &graph.expressions[root.0 as usize];
        if let ObjectKind::Call {
            operator,
            arguments,
        } = &expr.kind
        {
            let [child] = arguments.as_slice() else {
                return None;
            };
            let call = &graph.operators[operator.0 as usize];
            if !matches!(&graph.operator_objects[call.object.0 as usize],
                OperatorObject::Builtin { registry, key, .. } if registry == crate::frel::CALCITE && key == "SqlStdOperatorTable.CAST")
            {
                return None;
            }
            let input = &graph.expressions[child.0 as usize];
            if types[expr.ty.0 as usize].kind != types[input.ty.0 as usize].kind {
                return None;
            }
            expr = input;
        }
        let ObjectKind::Literal { literal } = &expr.kind else {
            return None;
        };
        match &literal.value {
            LiteralValue::Null {} => Some(Self::Null(expr.ty)),
            LiteralValue::Integer { value } => Some(Self::Integer {
                ty: expr.ty,
                value: value.parse().ok()?,
            }),
            _ => None,
        }
    }

    pub(super) fn from_project(value: &ProjectValue) -> Option<Self> {
        match value {
            ProjectValue::Null(ty) => Some(Self::Null(*ty)),
            ProjectValue::Integer { ty, value } => Some(Self::Integer {
                ty: *ty,
                value: *value,
            }),
            ProjectValue::Call {
                key: "SqlStdOperatorTable.CAST",
                arguments,
                ..
            } => {
                let [TableOperand::Integer { ty, value }] = arguments.as_slice() else {
                    return None;
                };
                Some(Self::Integer {
                    ty: *ty,
                    value: *value,
                })
            }
            _ => None,
        }
    }

    pub(super) fn operand(self) -> TableOperand {
        match self {
            Self::Null(ty) => TableOperand::Null(ty),
            Self::Integer { ty, value } => TableOperand::Integer { ty, value },
            Self::Literal { ty, value } => ProjectValue::Literal {
                ty,
                value: std::rc::Rc::unwrap_or_clone(value),
            }
            .into(),
        }
    }
}

pub(super) fn as_output(operand: &TableOperand, output: TypeId) -> ProjectValue {
    let value = match operand {
        TableOperand::Integer { ty, value } => ProjectValue::Integer {
            ty: *ty,
            value: *value,
        },
        TableOperand::Column(column) | TableOperand::RepeatedColumn { column, .. } => {
            ProjectValue::Column(*column)
        }
        TableOperand::Null(ty) => ProjectValue::Null(*ty),
        TableOperand::Computed(value) => *value.clone(),
        TableOperand::Lambda { .. } | TableOperand::SearchRanges { .. } => {
            unreachable!("a SEARCH argument is never a scalar result")
        }
    };
    if value.ty() == output {
        return value;
    }
    ProjectValue::Call {
        registry: crate::frel::CALCITE,
        key: "SqlStdOperatorTable.CAST",
        arguments: vec![operand.clone()],
        ty: output,
        position: ObjectPosition::Absent {},
    }
}

fn integer_result(types: &mut TypeTable, number: i64, output: TypeId) -> ProjectValue {
    let ty = insert_type(
        types,
        SqlType {
            nullable: false,
            ..types.types[output.0 as usize].clone()
        },
    );
    as_output(&TableOperand::Integer { ty, value: number }, output)
}

pub(super) fn substitute<'a>(
    types: &mut TypeTable,
    values: impl IntoIterator<Item = &'a mut ProjectValue>,
    known: impl Fn(u32) -> Option<KnownValue>,
) -> Vec<usize> {
    reduce(types, values, known, true).affected().collect()
}

#[derive(Default)]
pub(super) struct Changes {
    /// Fields whose operator simplified after replacing its operands.
    pub(super) reduced: Vec<usize>,
    /// Fields that referenced a known input, even if the call stayed intact.
    pub(super) substituted: Vec<usize>,
    /// The projection executor evaluates all reducible expressions in one batch.
    pub(super) before_evaluation: Vec<(usize, ProjectValue)>,
    /// Candidates that can fold if an outer SELECT drops the failing sibling.
    pub(super) after_evaluation: Vec<(usize, ProjectValue)>,
    pub(super) failed_fields: Vec<usize>,
    pub(super) failed: bool,
}

impl Changes {
    pub(super) fn affected(&self) -> impl Iterator<Item = usize> + '_ {
        self.reduced.iter().chain(&self.substituted).copied()
    }
}

pub(super) fn reduce<'a>(
    types: &mut TypeTable,
    values: impl IntoIterator<Item = &'a mut ProjectValue>,
    known: impl Fn(u32) -> Option<KnownValue>,
    evaluate_batch: bool,
) -> Changes {
    let mut changes = Changes::default();
    let mut folded = Vec::new();
    let mut executor_casts = Vec::new();
    let mut casts_evaluable = true;
    for (index, value) in values.into_iter().enumerate() {
        if let Some(result) = filter::comparison::evaluate_known(types, value, &known) {
            folded.push((index, value, result));
            continue;
        }
        if let Some(reduction) = cast::substitute(types, value, &known) {
            changes.substituted.push(index);
            match reduction {
                cast::Reduction::Simple(replacement) => folded.push((index, value, replacement)),
                cast::Reduction::Executor(replacement) => {
                    executor_casts.push((index, value, replacement))
                }
                cast::Reduction::Unavailable => casts_evaluable = false,
            }
            continue;
        }
        if let Some(replacement) =
            interval::product(types, value).or_else(|| decimal::simplify(types, value, &known))
        {
            folded.push((index, value, replacement));
            continue;
        }
        match value {
            ProjectValue::Constant(_) | ProjectValue::Function { .. } => {}
            ProjectValue::Column(ProjectInput { field, ty }) => {
                if let Some(integer) = known(*field) {
                    changes.substituted.push(index);
                    *value = as_output(&integer.operand(), *ty);
                }
            }
            ProjectValue::Call {
                key,
                arguments,
                ty,
                position,
                ..
            } => {
                let mut replaced_column = false;
                for arg in &mut *arguments {
                    match arg {
                        TableOperand::Column(col) => {
                            if let Some(value) = known(col.field) {
                                changes.substituted.push(index);
                                *arg = value.operand();
                                replaced_column = true;
                            }
                        }
                        TableOperand::Computed(inner) => {
                            // An implicit cast of a column known to be NULL reduces to
                            // a typed NULL before evaluating the enclosing function.
                            if let ProjectValue::Call {
                                key: "SqlStdOperatorTable.CAST",
                                arguments,
                                ty,
                                ..
                            } = inner.as_ref()
                                && let [TableOperand::Column(col)] = arguments.as_slice()
                                && matches!(known(col.field), Some(KnownValue::Null(_)))
                            {
                                changes.substituted.push(index);
                                *arg = TableOperand::Null(*ty);
                            }
                        }
                        _ => {}
                    }
                }
                if *key == feldera_sql_rel_model::operators::SORT_ARRAY_KEY
                    && matches!(arguments.first(), Some(TableOperand::Null(_)))
                {
                    let replacement = ProjectValue::Null(*ty);
                    folded.push((index, value, replacement));
                    continue;
                }
                if ArrayReduction::from_key(key).is_some()
                    && let [TableOperand::Null(_)] = arguments.as_slice()
                    && crate::program::array::can_fold_null(&types.types[ty.0 as usize].kind)
                {
                    let replacement = ProjectValue::Null(*ty);
                    folded.push((index, value, replacement));
                    continue;
                }
                if *key == feldera_sql_rel_model::operators::ITEM_KEY
                    && let [source, index_arg] = arguments.as_mut_slice()
                {
                    let constant = match index_arg {
                        TableOperand::Null(ty) => Some(KnownValue::Null(*ty)),
                        TableOperand::Integer { ty, value } => Some(KnownValue::Integer {
                            ty: *ty,
                            value: *value,
                        }),
                        TableOperand::Computed(child) => {
                            let (nested, constant) = reduced_operand(types, child, &known);
                            if nested.failed {
                                changes.failed_fields.push(index);
                            }
                            if !nested.substituted.is_empty() {
                                changes.substituted.push(index);
                            }
                            constant
                        }
                        _ => None,
                    };
                    if let Some(constant) = constant
                        && let Some(result) =
                            super::array_item::selected(types, source, constant, *ty)
                    {
                        folded.push((index, value, result));
                    }
                    continue;
                }
                if let Some(test) = crate::program::null_test::NullTest::from_key(key) {
                    if let [TableOperand::Computed(child)] = arguments.as_mut_slice()
                        && matches!(
                            child.as_ref(),
                            ProjectValue::Call {
                                key: "SqlStdOperatorTable.MOD",
                                ..
                            }
                        )
                    {
                        let (nested, constant) = reduced_operand(types, child, &known);
                        if nested.failed {
                            changes.failed_fields.push(index);
                        }
                        if !nested.substituted.is_empty() {
                            changes.substituted.push(index);
                        }
                        if let Some(constant) = constant {
                            let replacement =
                                test.literal(*ty, matches!(constant, KnownValue::Null(_)));
                            folded.push((index, value, replacement));
                        }
                        continue;
                    }
                    let is_null = match arguments.as_slice() {
                        [TableOperand::Null(_)] => Some(true),
                        [TableOperand::Integer { .. }] => Some(false),
                        _ => None,
                    };
                    if let Some(is_null) = is_null {
                        changes.reduced.push(index);
                        *value = test.literal(*ty, is_null);
                    }
                    continue;
                }
                if replaced_column
                    && CollectionLength::from_key(key).is_some()
                    && matches!(arguments.as_slice(), [TableOperand::Null(_)])
                {
                    let replacement = ProjectValue::Null(*ty);
                    folded.push((index, value, replacement));
                    continue;
                }
                if replaced_column
                    && let Some(function) = StringSlice::from_key(key)
                    && let Some(result) =
                        crate::program::string_slice::evaluate_known(function, arguments, types)
                {
                    match result {
                        Ok(LiteralValue::Null {}) => {
                            let replacement = ProjectValue::Null(*ty);
                            folded.push((index, value, replacement));
                        }
                        Ok(literal) => {
                            let required = insert_type(
                                types,
                                SqlType {
                                    nullable: false,
                                    ..types.types[ty.0 as usize].clone()
                                },
                            );
                            let literal = ProjectValue::Literal {
                                ty: required,
                                value: literal,
                            };
                            let replacement = as_output(&literal.into(), *ty);
                            folded.push((index, value, replacement));
                        }
                        Err(_) => changes.failed_fields.push(index),
                    }
                    continue;
                }
                if replaced_column
                    && matches!(
                        *key,
                        "SqlLibraryOperators.IS_INF" | "SqlLibraryOperators.IS_NAN"
                    )
                {
                    let replacement = match arguments.as_slice() {
                        [TableOperand::Integer { .. }] => {
                            let literal_type = insert_type(
                                types,
                                SqlType {
                                    nullable: false,
                                    ..types.types[ty.0 as usize].clone()
                                },
                            );
                            let literal = ProjectValue::Literal {
                                ty: literal_type,
                                value: feldera_sql_rel_model::literals::LiteralValue::Boolean {
                                    value: false,
                                },
                            };
                            Some(as_output(&TableOperand::Computed(Box::new(literal)), *ty))
                        }
                        [TableOperand::Null(id)]
                            if !matches!(
                                types.types[id.0 as usize].kind,
                                TypeKind::Float { .. }
                            ) =>
                        {
                            Some(ProjectValue::Null(*ty))
                        }
                        _ => None,
                    };
                    if let Some(replacement) = replacement {
                        folded.push((index, value, replacement));
                        continue;
                    }
                }
                let [left, right] = arguments.as_slice() else {
                    continue;
                };
                if matches!(left, TableOperand::Null(_)) || matches!(right, TableOperand::Null(_)) {
                    if *key == "SqlStdOperatorTable.MOD" {
                        let closed = [left, right].iter().all(|arg| {
                            matches!(arg, TableOperand::Integer { .. } | TableOperand::Null(_))
                        });
                        if matches!(types.types[ty.0 as usize].kind, TypeKind::Null {}) {
                            // The executor cannot produce a literal of SQL type NULL.
                            if closed {
                                changes.failed_fields.push(index);
                            }
                        } else if replaced_column || closed {
                            let replacement = ProjectValue::Null(*ty);
                            folded.push((index, value, replacement));
                        }
                        continue;
                    }
                    // The executor reduces EXTRACT and DATE_TRUNC on a DATE
                    // proved null by a filter. TIME and TIMESTAMP stay calls.
                    let date_arg = match *key {
                        "SqlStdOperatorTable.EXTRACT" => Some(right),
                        "SqlLibraryOperators.DATE_TRUNC" => Some(left),
                        _ => None,
                    };
                    if let Some(TableOperand::Null(input)) = date_arg
                        && matches!(types.types[input.0 as usize].kind, TypeKind::Date {})
                    {
                        let replacement = ProjectValue::Null(*ty);
                        folded.push((index, value, replacement));
                        continue;
                    }
                    if matches!(
                        *key,
                        "SqlStdOperatorTable.CHECKED_PLUS"
                            | "SqlStdOperatorTable.CHECKED_MINUS"
                            | "SqlStdOperatorTable.CHECKED_MULTIPLY"
                            | "SqlStdOperatorTable.CHECKED_DIVIDE"
                            | "SqlStdOperatorTable.PLUS"
                            | "SqlStdOperatorTable.MINUS"
                            | "SqlStdOperatorTable.MULTIPLY"
                            | "SqlStdOperatorTable.DIVIDE"
                    ) {
                        changes.reduced.push(index);
                        *value = ProjectValue::Null(*ty);
                    }
                    continue;
                }
                let literal = |arg: &TableOperand| match arg {
                    TableOperand::Integer { value, .. } => Some(*value),
                    _ => None,
                };
                let (lhs, rhs) = (literal(left), literal(right));
                let identity = match (*key, lhs, rhs) {
                    ("SqlStdOperatorTable.CHECKED_PLUS", Some(0), _)
                    | ("SqlStdOperatorTable.CHECKED_MULTIPLY", Some(1), _) => Some(right),
                    (
                        "SqlStdOperatorTable.CHECKED_PLUS" | "SqlStdOperatorTable.CHECKED_MINUS",
                        _,
                        Some(0),
                    )
                    | (
                        "SqlStdOperatorTable.CHECKED_MULTIPLY"
                        | "SqlStdOperatorTable.CHECKED_DIVIDE",
                        _,
                        Some(1),
                    ) => Some(left),
                    _ => None,
                };
                if let Some(operand) = identity {
                    let mut simplified = match operand {
                        TableOperand::Integer { value, .. } => integer_result(types, *value, *ty),
                        _ => as_output(operand, *ty),
                    };
                    if let ProjectValue::Call {
                        position: cast_pos, ..
                    } = &mut simplified
                        && matches!(operand, TableOperand::Column(_))
                    {
                        *cast_pos = position.clone();
                    }
                    changes.reduced.push(index);
                    *value = simplified;
                    continue;
                }
                let (Some(l), Some(r)) = (lhs, rhs) else {
                    continue;
                };
                let TypeKind::Integer {
                    width,
                    signed: true,
                } = types.types[ty.0 as usize].kind
                else {
                    continue;
                };
                let result = match *key {
                    "SqlStdOperatorTable.CHECKED_PLUS" => l.checked_add(r),
                    "SqlStdOperatorTable.CHECKED_MINUS" => l.checked_sub(r),
                    "SqlStdOperatorTable.CHECKED_MULTIPLY" => l.checked_mul(r),
                    "SqlStdOperatorTable.CHECKED_DIVIDE" => l.checked_div(r),
                    // Java evaluates MIN_VALUE % -1 to zero at every integer width.
                    "SqlStdOperatorTable.MOD" if r == -1 => Some(0),
                    "SqlStdOperatorTable.MOD" => l.checked_rem(r),
                    _ => continue,
                };
                if let Some(number) = result.filter(|n| width.contains_signed(*n)) {
                    let replacement = integer_result(types, number, *ty);
                    folded.push((index, value, replacement));
                } else {
                    changes.failed_fields.push(index);
                }
            }
            ProjectValue::Null(_) | ProjectValue::Integer { .. } | ProjectValue::Literal { .. } => {
            }
        }
    }
    // Calcite evaluates a projection's reducible constants together. A
    // checked arithmetic error leaves that batch for runtime evaluation.
    changes.failed = !changes.failed_fields.is_empty();
    if casts_evaluable {
        folded.extend(executor_casts);
    }
    if evaluate_batch && !changes.failed {
        for (index, field, replacement) in folded {
            changes.reduced.push(index);
            changes
                .before_evaluation
                .push((index, std::mem::replace(field, replacement)));
        }
    } else {
        changes
            .after_evaluation
            .extend(folded.into_iter().map(|(i, _, result)| (i, result)));
    }
    changes
}
