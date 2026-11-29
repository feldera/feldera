//! Apply a projection to each literal tuple while preserving its multiplicity.
use crate::{
    Failure,
    program::graph::{ProjectValue, append_integer, append_literal},
    unsupported,
};
use feldera_sql_rel_model::{
    TypeId, literals::LiteralValue, program::Program, relation_properties::Properties,
    types::TypeKind,
};

use super::super::{
    Projection,
    constants::{self, KnownValue},
};

/// Fold a literal input in place or keep the Project when its expressions
/// must still run on the input rows.
pub(in crate::program::table) fn project_or_append(
    program: &mut Program,
    relation: u32,
    output: TypeId,
    fields: &mut [Projection],
    context: &mut super::QueryContext,
) -> Result<u32, Failure> {
    let input = program.producers.relations[relation as usize].row;
    let TypeKind::Row {
        fields: columns, ..
    } = &program.table.type_table.types[input.0 as usize].kind
    else {
        return Err(unsupported("expected a VALUES row type"));
    };
    let width = columns.len();
    let fold = if program.context.options.language.optimization_level >= 2 {
        !batch_failed(program, relation as usize, width, fields)
    } else {
        fields.iter().all(|f| {
            matches!(
                f.value,
                ProjectValue::Integer { .. } | ProjectValue::Literal { .. } | ProjectValue::Null(_)
            )
        })
    };
    if fold
        && project(
            program,
            relation,
            output,
            fields.iter().map(|p| &p.value),
            context,
        )?
    {
        return Ok(relation);
    }
    Ok(crate::program::graph::append_project_on(
        program,
        relation,
        input,
        output,
        fields.iter().map(|f| &f.value),
    ))
}

/// Replace a column reference only when every tuple supplies the same value.
/// Rex still substitutes these inputs when a sibling prevents batch evaluation.
fn batch_failed(
    program: &mut Program,
    relation: usize,
    width: usize,
    fields: &mut [Projection],
) -> bool {
    let cells = &program.expressions.relation_uses[relation].roots;
    let known: Vec<_> = (0..width)
        .map(|i| {
            let mut column = cells.iter().skip(i).step_by(width);
            let first = KnownValue::from_root(program, *column.next()?)?;
            column
                .all(|&id| KnownValue::from_root(program, id) == Some(first))
                .then_some(first)
        })
        .collect();
    let failed = fields.iter().any(|f| f.evaluation_failed);
    let restore = |field: &mut Projection| {
        // Type-based null tests simplify before the executor runs.
        if let Some(original) = field.before_evaluation.take()
            && crate::program::null_test::NullTest::on_column(&original).is_none()
        {
            field.value = original;
            field.reduced = false;
            true
        } else {
            false
        }
    };
    if failed {
        fields.iter_mut().for_each(|field| {
            restore(field);
        });
    }
    let changes = constants::reduce(
        &mut program.table.type_table,
        fields.iter_mut().map(|f| &mut f.value),
        |i| known[i as usize],
        !failed,
    );
    for i in changes.affected() {
        fields[i].reduced = true;
    }
    if changes.failed && !failed {
        // Substitution can expose a new failure, for example 1 / a when
        // every input row has a = 0. Restore its previously evaluated siblings.
        for field in fields
            .iter_mut()
            .filter_map(|field| restore(field).then_some(field))
        {
            let changed = constants::reduce(
                &mut program.table.type_table,
                [&mut field.value],
                |i| known[i as usize],
                false,
            );
            field.reduced = changed.affected().next().is_some();
        }
    }
    failed || changes.failed
}

fn checked_arithmetic(value: &ProjectValue) -> bool {
    matches!(
        value,
        ProjectValue::Call {
            key: "SqlStdOperatorTable.CHECKED_PLUS"
                | "SqlStdOperatorTable.CHECKED_MINUS"
                | "SqlStdOperatorTable.CHECKED_MULTIPLY"
                | "SqlStdOperatorTable.CHECKED_DIVIDE",
            ..
        }
    )
}

pub(in crate::program::table) fn project<'a>(
    program: &mut Program,
    relation: u32,
    output: TypeId,
    fields: impl IntoIterator<Item = &'a ProjectValue>,
    context: &mut super::QueryContext,
) -> Result<bool, Failure> {
    let index = relation as usize;
    let Properties::Values { tuples } = program.properties.relations[index].fields else {
        return Err(unsupported("expected a VALUES projection input"));
    };
    let row = program.producers.relations[index].row;
    let TypeKind::Row {
        fields: columns, ..
    } = &program.table.type_table.types[row.0 as usize].kind
    else {
        return Err(unsupported("expected a VALUES row type"));
    };
    let width = columns.len();
    let roots = program.expressions.relation_uses[index].roots.clone();
    let fields: Vec<_> = fields.into_iter().collect();
    let first_literal = program.expressions.expressions.len();
    let mut result = Vec::new();
    for i in 0..tuples as usize {
        for field in &fields {
            let mut value;
            let field = if checked_arithmetic(field) {
                let known = roots[i * width..(i + 1) * width]
                    .iter()
                    .map(|&root| KnownValue::from_root(program, root))
                    .collect::<Vec<_>>();
                value = (*field).clone();
                constants::reduce(
                    &mut program.table.type_table,
                    [&mut value],
                    |j| known[j as usize],
                    true,
                );
                // ValuesReduceRule can replace the Project only when every
                // result is a literal. A nullability cast also keeps the Project.
                if matches!(value, ProjectValue::Call { .. }) {
                    program.expressions.expressions.truncate(first_literal);
                    return Ok(false);
                }
                &value
            } else {
                field
            };
            result.push(match field {
                ProjectValue::Column(c) => roots[i * width + c.field as usize],
                ProjectValue::Integer { ty, value } => append_integer(program, *ty, *value),
                ProjectValue::Literal { ty, value } => append_literal(program, *ty, value.clone()),
                ProjectValue::Null(ty) => append_literal(program, *ty, LiteralValue::Null {}),
                field
                    if let Some((test, column, ty)) =
                        crate::program::null_test::NullTest::on_column(field) =>
                {
                    let input = roots[i * width + column.field as usize];
                    let null = crate::program::null_test::known_nullness(program, input)
                        .ok_or_else(|| {
                            unsupported("expected a literal VALUES cell in the null predicate")
                        })?;
                    append_literal(
                        program,
                        ty,
                        LiteralValue::Boolean {
                            value: test.result(null),
                        },
                    )
                }
                ProjectValue::Call { .. } => {
                    return Err(unsupported("folding a computed projection over VALUES"));
                }
            });
        }
    }
    program.expressions.relation_uses[index].roots = result;
    program.producers.relations[index].row = output;
    // COUNT(*) can replace the tuple under a discarded project. Its next
    // consumer reuses the input environment for this same VALUES producer.
    for environment in &mut program.table.environments {
        if let feldera_sql_rel_model::input_uses::InputOwner::Relations { inputs } =
            &environment.owner
            && inputs.as_slice() == [relation]
        {
            environment.row = output;
        }
    }
    program.properties.relations[index].metadata.hints.clear();
    context.pruned_projects = true;
    Ok(true)
}
