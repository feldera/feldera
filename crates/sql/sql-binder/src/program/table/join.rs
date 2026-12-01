//! Resolve the two input scopes of a binary table join. Its ON condition sees
//! the declared types. Its SELECT list sees the null extension of outer joins.
mod chain;
mod computed_keys;
mod condition;
mod projected;
mod selection;
mod unnest;

use super::scope::{Field, resolve};
use super::{
    BoundQuery, DeclarationTokens, Failure, Projection, QueryText, TableColumn, append_table_scan,
    declared_columns, identity_projection, insert_row_fields, projection_item, render_column,
    render_projection, unsupported,
};
use crate::{
    Expr, Select, SelectItem, TableFactor,
    frel::CALCITE,
    program::{
        OutputNames,
        graph::{ProjectInput, ProjectValue, append_join, append_project_on, append_values},
        projected_row, without_parentheses,
    },
};
use feldera_sql_rel_model::{
    TypeId, expression_objects::ObjectPosition, program::Program, relation_metadata::Hint,
    relation_properties::JoinKind,
};
use sqlparser_064::ast::{SelectItemQualifiedWildcardKind, WildcardAdditionalOptions};

enum JoinSource {
    Table { schema: u32, hint: Hint },
    Relation { id: u32 },
}

pub(super) struct Input {
    // Each FROM alias owns a contiguous range in the physical input row.
    qualifiers: Vec<(String, usize)>,
    source: JoinSource,
    pub(super) sql: QueryText,
    pub(super) columns: Vec<TableColumn>,
    pub(super) row: TypeId,
    pub(super) warnings: Vec<feldera_sql_rel_model::diagnostics::FrontendWarning>,
    allocated: std::ops::Range<u32>,
}

impl Input {
    pub(super) fn scope(&self) -> super::ColumnReferences<'_> {
        debug_assert_eq!(self.qualifiers.len(), 1);
        super::ColumnReferences::validated(&self.columns, &self.qualifiers[0].0)
    }

    fn qualifier(&self, index: usize) -> &str {
        let scope = self.qualifiers.partition_point(|(_, end)| *end <= index);
        &self.qualifiers[scope].0
    }

    pub(super) fn bind(
        program: &mut Program,
        factor: &TableFactor,
        tokens: &DeclarationTokens<'_>,
        context: &mut super::QueryContext,
        depth: usize,
        eager: bool,
        recursive_from: bool,
    ) -> Result<Self, Failure> {
        let first = program.table.relations;
        if matches!(factor, TableFactor::Derived { .. }) {
            let (qualifier, sql, mut query) =
                super::subquery::bind_input(program, factor, tokens, context, depth)?;
            let id = query.relation;
            query.projection_history.attach(program, id);
            let hint = Hint {
                name: "alias".into(),
                position: tokens.relation_position(factor)?,
                inherit_path: Vec::new(),
                list: vec![qualifier.clone()],
                options: Vec::new(),
            };
            super::subquery::apply_derived_hint(
                program,
                id,
                hint,
                super::subquery::selects_filtered_join(factor),
            );
            let columns: Vec<_> = query
                .fields
                .into_iter()
                .map(|(name, ty)| TableColumn { name, ty })
                .collect();
            return Ok(Self {
                qualifiers: vec![(qualifier, columns.len())],
                source: JoinSource::Relation { id },
                sql,
                columns,
                row: program.producers.relations[id as usize].row,
                warnings: query.warnings,
                allocated: first..program.table.relations,
            });
        }
        let table = crate::table_factor_input(factor, false)?;
        let (schema, columns) = declared_columns(program, &table)?;
        let row = insert_row_fields(
            program,
            columns.iter().map(|c| (c.name.name.as_str(), c.ty)),
        );
        let hint = super::scan_hint(
            &program.catalog.schemas[schema as usize].name.name,
            factor,
            tokens,
        )?;
        let reference = |quoted| {
            let id = |name: &str| {
                if quoted {
                    format!("`{name}`")
                } else {
                    name.to_owned()
                }
            };
            let mut sql = id(&table.name);
            if !context.forward_views.contains_key(&table.name) {
                sql = format!("{}.{sql}", id("schema"));
            }
            if !recursive_from || matches!(factor, TableFactor::Table { alias: Some(_), .. }) {
                sql.push_str(&format!(" AS {}", id(&table.qualifier)));
            }
            sql
        };
        let sql = QueryText {
            pretty: reference(true),
            diagnostic: reference(false),
        };
        // A derived right input may allocate scans while binding. In that case
        // allocate the named left scan now to preserve SQL construction order.
        let source = if eager {
            JoinSource::Relation {
                id: append_table_scan(program, schema, row, hint)?,
            }
        } else {
            JoinSource::Table { schema, hint }
        };
        Ok(Self {
            qualifiers: vec![(table.qualifier, columns.len())],
            source,
            sql,
            columns,
            row,
            warnings: vec![],
            allocated: first..program.table.relations,
        })
    }

    pub(super) fn scan(
        &self,
        program: &mut Program,
        empty: bool,
        context: &mut super::QueryContext,
    ) -> Result<u32, Failure> {
        if empty {
            self.discard(context);
            return append_values(program, self.row, 0, Vec::new());
        }
        match &self.source {
            JoinSource::Table { schema, hint } => {
                append_table_scan(program, *schema, self.row, hint.clone())
            }
            JoinSource::Relation { id } => Ok(*id),
        }
    }

    fn discard(&self, context: &mut super::QueryContext) {
        context.discarded_inputs.extend(self.allocated.clone());
    }

    fn sql(&self, quoted: bool) -> &str {
        if quoted {
            &self.sql.pretty
        } else {
            &self.sql.diagnostic
        }
    }
}

pub(in crate::program) fn is_join(select: &Select) -> bool {
    select.from.len() > 1 || select.from.iter().any(|from| !from.joins.is_empty())
}

fn projection(
    program: &mut Program,
    select: &Select,
    fields: &[Field<'_>],
    tokens: &DeclarationTokens<'_>,
) -> Result<Vec<Projection>, Failure> {
    let mut names = OutputNames::default();
    let mut result = Vec::new();
    for item in &select.projection {
        let (qualifier, options) = match item {
            SelectItem::Wildcard(options) => (None, options),
            SelectItem::QualifiedWildcard(
                SelectItemQualifiedWildcardKind::ObjectName(q),
                options,
            ) => (
                Some(crate::resolved_name(crate::relation_ident(q)?)),
                options,
            ),
            _ => {
                let (expr, alias) = projection_item(item)?;
                let scope = super::scope::Scope::Join(fields, tokens);
                let p = scope.project(program, expr, alias, tokens, result.len())?;
                names.record(&p.name.name);
                result.push(p);
                continue;
            }
        };
        if options != &WildcardAdditionalOptions::default() {
            return Err(unsupported("modified wildcard over a join"));
        }
        let start = result.len();
        for field in fields
            .iter()
            .filter(|f| qualifier.as_deref().is_none_or(|q| q == f.qualifier))
        {
            let mut p = field.project(None);
            if let Some(name) = names.disambiguate(&p.name.name) {
                let mut output = p.name.clone();
                output.name = name;
                p.assign_output_name(output);
            }
            result.push(p);
        }
        if start == result.len() {
            return Err(unsupported("unknown qualifier in join wildcard"));
        }
    }
    Ok(result)
}

pub(in crate::program) use chain::bind;

fn bind_pair(
    program: &mut Program,
    select: Option<&Select>,
    tokens: &DeclarationTokens<'_>,
    context: &mut super::QueryContext,
    [left, right]: [&Input; 2],
    clause: &chain::JoinClause<'_>,
) -> Result<BoundQuery, Failure> {
    let groups = match select.map(|s| &s.group_by) {
        Some(sqlparser_064::ast::GroupByExpr::Expressions(groups, _)) => groups.as_slice(),
        Some(_) => {
            return Err(unsupported(
                "expected ordinary grouping expressions over a join",
            ));
        }
        None => &[],
    };
    let chain::JoinClause {
        kind,
        separator,
        on,
        ..
    } = *clause;
    // Calcite normalizes RIGHT to LEFT and projects the original column order.
    let swapped = kind == JoinKind::Right;
    let physical_kind = if swapped { JoinKind::Left } else { kind };
    let inputs = if swapped {
        [right, left]
    } else {
        [left, right]
    };
    let mut fields = Vec::new();
    let mut nullable_types = Default::default();
    for (side, input) in inputs.iter().enumerate() {
        let extend =
            physical_kind == JoinKind::Full || physical_kind == JoinKind::Left && side == 1;
        for (index, column) in input.columns.iter().enumerate() {
            let ty = if extend {
                super::types::nullable_type(
                    &mut program.table.type_table,
                    column.ty,
                    &mut nullable_types,
                    feldera_sql_rel_model::ValidationLimits::default().depth,
                )?
            } else {
                column.ty
            };
            fields.push(Field {
                column,
                qualifier: input.qualifier(index),
                index: fields.len(),
                output: ty,
            });
        }
    }
    // A WHERE on a Cartesian product can supply both its join keys and its
    // input filters. Retain the clause spelling for the validated SQL text.
    let optimize = program.context.options.language.optimization_level >= 2;
    let cartesian = optimize && on.is_none() && physical_kind == JoinKind::Inner;
    let selection_expr = select.and_then(|s| s.selection.as_ref());
    let (join_expr, clause) = if cartesian {
        (selection_expr, selection::Clause::Where(physical_kind))
    } else {
        (on, selection::Clause::On(physical_kind))
    };
    let comparisons = |types: &feldera_sql_rel_model::TypeTable| {
        let Some(select) = select else {
            return Ok(Vec::new());
        };
        crate::program::equality::comparisons(select, types, tokens, |expr| {
            resolve(&fields, expr, tokens)
                .ok()
                .map(|field| field.column.ty)
        })
    };
    let mut condition = condition::bind(program, join_expr, inputs, clause, &fields, tokens)
        .map_err(|e| {
            crate::program::equality::validated_error(e, || comparisons(&program.table.type_table))
        })?;
    let selection = if cartesian {
        selection::Selection {
            filters: std::mem::take(&mut condition.filters),
            sql: condition.sql.take(),
            kind: physical_kind,
        }
    } else {
        selection::Selection::bind(
            program,
            selection_expr,
            inputs,
            &fields,
            physical_kind,
            tokens,
        )?
    };
    let reduced = selection.kind;
    // Push an impossible ON condition to the input that the join may discard.
    // A subsequent WHERE reduction can only discard additional rows.
    let empty_input = if optimize && condition.never_matches() {
        match physical_kind {
            JoinKind::Left => Some(1),
            JoinKind::Inner => Some(0),
            JoinKind::Full if reduced == JoinKind::Right => Some(0),
            JoinKind::Full if reduced == JoinKind::Left => Some(1),
            _ => None,
        }
    } else {
        None
    };
    let mut sql_fields = fields.clone();
    if swapped {
        sql_fields.rotate_left(inputs[0].columns.len());
    }
    for (index, field) in sql_fields.iter_mut().enumerate() {
        field.index = index;
    }
    let mut aggregate = select
        .map(|select| {
            super::aggregate::BoundAggregate::bind(
                program,
                select,
                groups,
                super::scope::Scope::Join(&sql_fields, tokens),
                tokens,
            )
        })
        .transpose()?
        .flatten();
    let mut projection = match (select, &mut aggregate) {
        (_, Some(aggregate)) => std::mem::take(&mut aggregate.projection),
        (Some(select), None)
            if !groups.is_empty()
                || matches!(
                    select.distinct,
                    Some(sqlparser_064::ast::Distinct::Distinct)
                ) =>
        {
            return Err(unsupported("grouping a join without aggregate calls"));
        }
        (Some(select), None) => projection(program, select, &sql_fields, tokens)?,
        (None, None) => sql_fields.iter().map(|field| field.project(None)).collect(),
    };
    let left_width = inputs[0].columns.len();
    let projected_on = |on: &condition::Condition| {
        (optimize && join_expr.is_some() && !cartesian)
            .then(|| projected::ProjectedCondition::from_on(on, inputs))
            .flatten()
    };
    // A standalone ON expression can be projected before WHERE reduces the
    // join. A conjunct left behind by predicate pushdown is projected later.
    let early_project = if swapped || condition.filters.is_empty() || !condition.has_residual {
        projected_on(&condition)
    } else {
        None
    };
    let mut rewritten_fields = Vec::new();
    if optimize {
        let fixed_inputs = condition.filters.iter().filter(|_| {
            reduced == JoinKind::Inner
                && (early_project.is_none() || physical_kind == JoinKind::Inner)
        });
        for filter in selection.filters.iter().chain(fixed_inputs) {
            let offset = if (filter.side == 1) != swapped {
                left.columns.len()
            } else {
                0
            };
            if aggregate.is_some() {
                if filter.empty()
                    || super::constants::fixed_column(
                        &mut program.table.type_table,
                        Some(&filter.predicate),
                    )
                    .is_some()
                {
                    return Err(unsupported(
                        "aggregate over a join with constant input fields",
                    ));
                }
            } else {
                rewritten_fields.extend(filter.substitute(program, &mut projection, offset));
            }
        }
    }
    // Constant substitution uses the validated join. A subsequent reduction
    // may push more ON predicates down without making them SELECT constants.
    if reduced != physical_kind && condition.has_residual && early_project.is_none() {
        condition = condition::bind(
            program,
            on,
            inputs,
            selection::Clause::On(reduced),
            &fields,
            tokens,
        )?;
    }
    if early_project.is_none()
        && selection.filters.iter().any(|selection| {
            selection.filters_input()
                && condition.filters.iter().any(|on| on.side == selection.side)
        })
    {
        return Err(unsupported(
            "ON and WHERE predicates on the same input require a combined filter",
        ));
    }
    let output = projection
        .iter()
        .map(|p| (p.name.clone(), p.value.ty()))
        .collect::<Vec<_>>();
    let relation = if selection.filters.iter().any(selection::JoinFilter::empty) {
        left.discard(context);
        right.discard(context);
        let output_row = projected_row(program, &output);
        append_values(program, output_row, 0, vec![])?
    } else if (empty_input == Some(1) || condition.unique_right_key)
        && kind == JoinKind::Left
        && reduced == JoinKind::Left
        && selection
            .filters
            .iter()
            .all(|f| f.filters_input() && f.side == 0)
        && aggregate.is_none()
        && projection.iter_mut().all(|p| {
            let mut left_only = true;
            p.value
                .visit_columns(&mut |column| left_only &= (column.field as usize) < left_width);
            left_only
        })
    {
        // With zero or one match, a left join preserves the left multiplicity.
        right.discard(context);
        let scan = left.scan(program, false, context)?;
        let input = selection.filters.iter().fold(scan, |input, filter| {
            filter.attach_to_input(program, input, context)
        });
        let row = projected_row(program, &output);
        append_project_on(
            program,
            input,
            left.row,
            row,
            projection.iter().map(|p| &p.value),
        )
    } else {
        // Keep scan allocation in SQL order, even when the join swaps operands.
        let mut relations = [
            left.scan(program, empty_input == Some(usize::from(swapped)), context)?,
            right.scan(program, empty_input == Some(usize::from(!swapped)), context)?,
        ];
        if empty_input.is_some() {
            condition.value =
                super::filter::conjunction::literal(&mut program.table.type_table, true);
        }
        if swapped {
            relations.swap(0, 1);
        }
        for filter in &condition.filters {
            filter.attach(program, &mut relations, context);
        }
        let (relation, row) = if let Some(project) = early_project {
            project.append(
                program,
                relations,
                &fields,
                physical_kind,
                &selection,
                context,
            )?
        } else {
            for filter in &selection.filters {
                filter.attach(program, &mut relations, context);
            }
            // Each matched right row fails this filter, regardless of how many
            // copies matched. Unmatched left rows keep their original weights.
            if reduced == JoinKind::Left
                && selection
                    .filters
                    .iter()
                    .any(|f| f.requires_missing_right_row(program, left_width, inputs[1]))
                && let Some(input) = crate::program::graph::distinct_input(program, relations[1])
            {
                context.discarded_inputs.insert(relations[1]);
                relations[1] = input;
            }
            let (relation, row) = if let Some(project) = projected_on(&condition) {
                project.append_after_reduction(
                    program,
                    relations,
                    &fields,
                    physical_kind,
                    reduced,
                    context,
                )?
            } else if optimize
                && let Some(join) = computed_keys::project(
                    program,
                    relations,
                    inputs,
                    &fields,
                    physical_kind,
                    reduced,
                    &condition.value,
                )?
            {
                join
            } else {
                build_join(
                    program,
                    relations,
                    physical_kind,
                    reduced,
                    &fields,
                    left_width,
                    &condition.value,
                )?
            };
            let relation = selection.filters.iter().fold(relation, |relation, filter| {
                filter.after_join(program, relation, None)
            });
            (relation, row)
        };
        let (relation, row) = if swapped {
            let row_type = row_type(program, &sql_fields);
            let (first, second) = fields.split_at(inputs[0].columns.len());
            let reorder = second
                .iter()
                .chain(first)
                .map(|f| {
                    ProjectValue::Column(ProjectInput {
                        field: f.index as u32,
                        ty: f.output,
                    })
                })
                .collect::<Vec<_>>();
            (
                append_project_on(program, relation, row, row_type, reorder.iter()),
                row_type,
            )
        } else {
            (relation, row)
        };
        if let Some(aggregate) = &aggregate {
            if reduced != physical_kind {
                return Err(unsupported("aggregate over a reduced outer join"));
            }
            let output_row = projected_row(program, &output);
            aggregate
                .append(
                    program,
                    super::aggregate::AggregateInput::relation(program, relation, fields.len()),
                    output_row,
                    &projection,
                    None,
                )?
                .0
        } else if identity_projection(fields.len(), &projection) {
            relation
        } else {
            let output_row = projected_row(program, &output);
            append_project_on(
                program,
                relation,
                row,
                output_row,
                projection.iter().map(|p| &p.value),
            )
        }
    };
    let sql = |quoted| {
        let mut sql = select.map_or_else(String::new, |select| {
            format!(
                "{} {}\nFROM ",
                crate::program::select_keyword(select),
                render_projection(&projection, quoted)
            )
        });
        sql.push_str(left.sql(quoted));
        sql.push_str(separator);
        sql.push_str(right.sql(quoted));
        if let Some(text) = &condition.sql {
            sql.push_str(" ON ");
            sql.push_str(if quoted {
                &text.pretty
            } else {
                &text.diagnostic
            });
        }
        if let Some(text) = &selection.sql {
            sql.push_str("\nWHERE ");
            sql.push_str(if quoted {
                &text.pretty
            } else {
                &text.diagnostic
            });
        }
        sql
    };
    let mut text = QueryText {
        pretty: sql(true),
        diagnostic: sql(false),
    };
    let mut warnings = Vec::new();
    if let Some(aggregate) = aggregate {
        aggregate.render_grouping(&mut text);
        warnings.extend(aggregate.warnings);
    }
    warnings.extend(comparisons(&program.table.type_table)?);

    Ok(BoundQuery {
        projection_history: super::subquery::ProjectionHistory::after_rewrite(
            program,
            relation,
            rewritten_fields,
        ),
        kind: "SELECT",
        fields: output,
        warnings,
        relation,
        text,
    })
}

fn row_type(program: &mut Program, fields: &[Field<'_>]) -> TypeId {
    projected_row(
        program,
        &fields
            .iter()
            .map(|f| (f.column.name.clone(), f.output))
            .collect::<Vec<_>>(),
    )
}

/// Simplifying an outer join can strengthen its output types. SQL consumers
/// still see the validated row, so restore its nullable fields at the boundary.
fn build_join(
    program: &mut Program,
    inputs: [u32; 2],
    declared: JoinKind,
    reduced: JoinKind,
    fields: &[Field<'_>],
    left_width: usize,
    condition: &ProjectValue,
) -> Result<(u32, TypeId), Failure> {
    let declared_row = row_type(program, fields);
    if reduced == declared {
        return Ok((
            append_join(program, inputs, declared_row, declared, condition)?,
            declared_row,
        ));
    }
    let physical = reduced_fields(fields, left_width, reduced);
    let row = row_type(program, &physical);
    let join = append_join(program, inputs, row, reduced, condition)?;
    Ok(restore_nullability(program, join, fields, &physical))
}

fn reduced_fields<'a>(fields: &[Field<'a>], left_width: usize, kind: JoinKind) -> Vec<Field<'a>> {
    fields
        .iter()
        .cloned()
        .map(|mut field| {
            if !(kind == JoinKind::Full
                || kind == JoinKind::Left && field.index >= left_width
                || kind == JoinKind::Right && field.index < left_width)
            {
                field.output = field.column.ty;
            }
            field
        })
        .collect()
}

fn restore_nullability(
    program: &mut Program,
    join: u32,
    fields: &[Field<'_>],
    physical: &[Field<'_>],
) -> (u32, TypeId) {
    let declared_row = row_type(program, fields);
    let row = row_type(program, physical);
    if declared_row == row {
        return (join, row);
    }
    let restore = fields
        .iter()
        .zip(physical)
        .map(|(field, actual)| {
            let ty = actual.output;
            let value = ProjectValue::Column(ProjectInput {
                field: field.index as u32,
                ty,
            });
            if ty == field.output {
                value
            } else {
                ProjectValue::Call {
                    registry: CALCITE,
                    key: "SqlStdOperatorTable.CAST",
                    ty: field.output,
                    arguments: vec![value.into()],
                    position: ObjectPosition::Absent {},
                }
            }
        })
        .collect::<Vec<_>>();
    (
        append_project_on(program, join, row, declared_row, restore.iter()),
        declared_row,
    )
}
