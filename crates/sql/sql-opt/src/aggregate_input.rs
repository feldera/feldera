//! Project one indexed input for all components of a stream aggregate.
use crate::{
    aggregate_groups::row_parameters, compressed_field_type, inspect_references,
    project_indexed_value, project_used_fields, rebind_projected_aggregate, row_fields::RowFields,
    FieldRewriteError,
};
use feldera_sql_expr::SimplifyWarning;
use feldera_sql_ir::{
    Circuit, CircuitEditor, Error, ExpressionId, Field, InnerKind, NodeId, TypeId,
};
use std::collections::{BTreeSet, HashMap};

pub struct AggregateInput<'a> {
    pub pair: TypeId,
    pub row: TypeId,
    pub components: &'a [NodeId],
}

pub struct ProjectedAggregateInput {
    pub projection: ExpressionId,
    pub row: TypeId,
    pub components: Vec<ExpressionId>,
}

/// All components consume the same projected row. Within one component, two
/// closures that share a row declaration must receive the same replacement.
pub fn trim_aggregate_input<'a>(
    original: &'a Circuit,
    edit: &mut CircuitEditor,
    input: AggregateInput<'_>,
    reads: Vec<BTreeSet<Vec<usize>>>,
    next: &mut u64,
    warnings: &mut Vec<SimplifyWarning>,
) -> Result<Option<ProjectedAggregateInput>, FieldRewriteError<'a>> {
    if reads.len() != input.components.len() {
        return Err(Error::new("expected field reads for each aggregate component").into());
    }
    let Some(used) = aggregate_input_mask(original, input.row, reads)? else {
        return Ok(None);
    };
    if let Some(issue) = aggregate_binding_issue(original, input.components)? {
        return Err(FieldRewriteError::Binding(issue));
    }
    Ok(Some(project_aggregate_input(
        edit, input, used, next, warnings,
    )?))
}

pub(super) fn aggregate_input_mask(
    original: &Circuit,
    row: TypeId,
    reads: Vec<BTreeSet<Vec<usize>>>,
) -> Result<Option<Vec<bool>>, Error> {
    let paths = reads.into_iter().flatten().collect();
    RowFields::new(original).projection_mask(row.into(), &paths)
}

pub(super) fn aggregate_binding_issue<'a>(
    circuit: &'a Circuit,
    components: &[NodeId],
) -> Result<Option<crate::BindingDiagnostic<'a>>, Error> {
    for &part in components {
        if let Some(issue) = inspect_references(circuit, part, false)?.diagnostic {
            return Ok(Some(issue));
        }
    }
    Ok(None)
}

pub(super) fn project_aggregate_input(
    edit: &mut CircuitEditor,
    input: AggregateInput<'_>,
    used: Vec<bool>,
    next: &mut u64,
    warnings: &mut Vec<SimplifyWarning>,
) -> Result<ProjectedAggregateInput, Error> {
    let mut components = Vec::with_capacity(input.components.len());
    for &part in input.components {
        let mut replacements = Vec::new();
        let mut declarations = HashMap::new();
        for &(field, slot) in row_parameters(edit.node(part)?)? {
            let closure = edit.node(part)?.edge(field)?;
            let params = edit.node(closure)?.edges("parameters")?;
            let param = *params
                .get(slot)
                .ok_or_else(|| Error::new("missing aggregate row parameter"))?;
            let replacement = match declarations.entry(param) {
                std::collections::hash_map::Entry::Occupied(entry) => *entry.get(),
                std::collections::hash_map::Entry::Vacant(entry) => {
                    let ty = compressed_field_type(edit, input.row, 1, &used)?;
                    *entry
                        .insert(edit.derive_inner(param, [("type", Field::Reference(ty.into()))])?)
                }
            };
            replacements.push(replacement);
        }
        let result = rebind_projected_aggregate(edit, part, &replacements, &used)?;
        // Each occurrence in the new list has its own aggregate descriptor.
        components.push(if NodeId::from(result) == part {
            let fresh = edit.derive_inner(part, [])?;
            edit.expression(fresh)?
        } else {
            result
        });
    }
    let row = compressed_field_type(edit, input.row, 1, &used)?;
    let value = project_used_fields(edit, input.row, used, next)?;
    let projection = project_indexed_value(edit, input.pair, value, next, warnings)?;
    Ok(ProjectedAggregateInput {
        projection,
        row,
        components,
    })
}

impl ProjectedAggregateInput {
    /// The list constructor caches a fresh tuple of the new components' empty results.
    /// Later circuit expansion can observe both the tuple and its type by identity.
    pub fn aggregate_list(
        &self,
        edit: &mut CircuitEditor,
        row_variable: NodeId,
        original_empty_tuple: NodeId,
    ) -> Result<NodeId, Error> {
        let row = edit
            .derive_unlocated_inner(row_variable, [("type", Field::Reference(self.row.into()))])?;
        let empty_fields = self
            .components
            .iter()
            .map(|&part| edit.expression(edit.node(part.into())?.edge("emptySetResult")?))
            .collect::<Result<Vec<_>, _>>()?;
        let field_types = empty_fields
            .iter()
            .map(|&expr| edit.expression_type(expr).map(NodeId::from))
            .collect::<Result<Vec<_>, _>>()?;
        let ty = edit.tuple_type(original_empty_tuple, false, field_types)?;
        let empty = edit.tuple_with_type_at(original_empty_tuple, ty, &empty_fields)?;
        edit.inner_at(
            original_empty_tuple,
            InnerKind::AggregateList,
            [
                ("rowVar", Field::Reference(row)),
                (
                    "aggregates",
                    Field::Array(
                        self.components
                            .iter()
                            .map(|&part| Field::Reference(part.into()))
                            .collect(),
                    ),
                ),
                ("cachedEmptySetResult", Field::Reference(empty.into())),
            ],
        )
    }
}
