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

pub(in crate::program::table) fn project<'a>(
    program: &mut Program,
    relation: u32,
    output: TypeId,
    fields: impl IntoIterator<Item = &'a ProjectValue>,
    context: &mut super::QueryContext,
) -> Result<(), Failure> {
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
    let roots = std::mem::take(&mut program.expressions.relation_uses[index].roots);
    let fields: Vec<_> = fields.into_iter().collect();
    let mut result = Vec::new();
    for i in 0..tuples as usize {
        for field in &fields {
            result.push(match field {
                ProjectValue::Column(c) => roots[i * width + c.field as usize],
                ProjectValue::Integer { ty, value } => append_integer(program, *ty, *value),
                ProjectValue::Literal { ty, value } => append_literal(program, *ty, value.clone()),
                ProjectValue::Null(ty) => append_literal(program, *ty, LiteralValue::Null {}),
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
    Ok(())
}
