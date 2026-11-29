//! SQL lists grouping keys independently of the SELECT list. The aggregate
//! emits the keys in GROUP BY order, ahead of its aggregate calls.

use super::{Call, Input, Projection};
use crate::program::graph::{ProjectInput, ProjectValue};
use crate::program::table::{
    DeclarationTokens, Expr, Failure, QueryText, SelectItem, TableColumn, bind_field,
    column_ordinal, grouping, projection_item, unsupported,
};
use feldera_sql_rel_model::{diagnostics::FrontendWarning, program::Program};
use sqlparser_064::ast::{Spanned, visit_expressions};
use std::collections::{HashMap, HashSet};
use std::ops::ControlFlow;

pub(super) struct GroupKeys {
    pub(super) inputs: Vec<Input>,
    pub(super) clause: Vec<QueryText>,
    pub(super) warnings: Vec<FrontendWarning>,
    /// Scalar SELECT items, with their column reads resolved against the grouped row.
    pub(super) selected: Vec<Option<Projection>>,
}

impl GroupKeys {
    pub(super) fn bind(
        program: &mut Program,
        items: &[SelectItem],
        groups: &[Expr],
        columns: &[TableColumn],
        qualifier: &str,
        tokens: &DeclarationTokens<'_>,
    ) -> Result<Self, Failure> {
        let mut selected = Vec::with_capacity(items.len());
        let mut aggregate_aliases = HashSet::new();
        for (index, item) in items.iter().enumerate() {
            let (expr, alias) = projection_item(item)?;
            if Call::is_aggregate(item) {
                if let Some(alias) = alias {
                    aggregate_aliases.insert(super::super::identifier(alias).0.name);
                }
                selected.push(None);
            } else {
                let field = bind_field(program, expr, alias, columns, qualifier, tokens, index)?;
                selected.push(Some(field));
            }
        }
        let mut inputs = Vec::new();
        let mut clause = Vec::new();
        let mut warnings = Vec::new();
        let mut ordinals = HashMap::new();
        let mut grouped_columns = HashMap::new();
        for group in groups {
            let (key, selected_index) = grouping::group_expression(
                program,
                group,
                selected
                    .iter()
                    .enumerate()
                    .filter_map(|(i, p)| p.as_ref().map(|field| (i, field))),
                columns,
                qualifier,
                tokens,
            )?;
            if selected_index.is_some()
                && let Expr::Identifier(alias) = group
                && aggregate_aliases.contains(&alias.value.to_lowercase())
            {
                return Err(unsupported("GROUP BY alias also names an aggregate"));
            }
            let original = match selected_index {
                Some(i) => projection_item(&items[i])?.0,
                None => group,
            };
            let (inner, enclosing) = crate::program::without_parentheses(original);
            warnings.extend(crate::program::equality::key(
                &program.table.type_table,
                key.value.ty(),
                "GROUP BY",
                tokens,
                || match inner {
                    Expr::Function(call) => tokens.call_position(call.name.span(), enclosing),
                    _ => tokens.literal_position(original),
                },
            )?);
            clause.push(QueryText {
                pretty: key.pretty.clone(),
                diagnostic: key.diagnostic,
            });
            if ordinals.contains_key(&key.pretty) {
                continue;
            }
            let ordinal = inputs.len() as u32;
            ordinals.insert(key.pretty.clone(), ordinal);
            let column = column_ordinal(inner, columns, qualifier).ok().map(|index| {
                grouped_columns.insert(index as u32, ordinal);
                &columns[index].name.name
            });
            let name = selected
                .iter()
                .flatten()
                .rev()
                .find(|p| p.pretty == key.pretty)
                .map(|p| &p.name.name)
                .or(column)
                .cloned()
                .unwrap_or_else(|| format!("$f{ordinal}"));
            inputs.push(Input {
                value: key.value,
                sql: key.pretty,
                name,
            });
        }
        for (item, output) in items.iter().zip(&mut selected) {
            let Some(output) = output else { continue };
            if let Some(&field) = ordinals.get(&output.pretty) {
                output.value = ProjectValue::Column(ProjectInput {
                    field,
                    ty: output.value.ty(),
                });
            } else {
                // Validation precedes constant folding: NULL + an ungrouped
                // column is still an illegal reference, even if its Rex is NULL.
                let (expr, _) = projection_item(item)?;
                let ungrouped = visit_expressions(expr, |part| {
                    if let Ok(column) = column_ordinal(part, columns, qualifier)
                        && !grouped_columns.contains_key(&(column as u32))
                    {
                        return ControlFlow::Break(());
                    }
                    ControlFlow::Continue(())
                });
                if ungrouped.is_break() {
                    return Err(unsupported("SELECT reads an ungrouped column"));
                }
                grouping::remap_inputs(&mut output.value, &grouped_columns)?;
            }
        }
        Ok(Self {
            inputs,
            clause,
            warnings,
            selected,
        })
    }
}
