//! Resolve the two input scopes of a binary table join. Its ON condition sees
//! the declared types. Its SELECT list sees the null extension of outer joins.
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
    Expr, Select, SelectItem, Spanned, TableFactor,
    frel::CALCITE,
    local_name,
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
use sqlparser_064::ast::{
    JoinConstraint, JoinOperator, SelectItemQualifiedWildcardKind, TableWithJoins,
    WildcardAdditionalOptions,
};

enum JoinSource {
    Table {
        schema: u32,
        name: String,
        hint: Hint,
    },
    Relation {
        id: u32,
    },
}

struct Input {
    qualifier: String,
    source: JoinSource,
    sql: QueryText,
    columns: Vec<TableColumn>,
    row: TypeId,
    warnings: Vec<feldera_sql_rel_model::diagnostics::FrontendWarning>,
    allocated: std::ops::Range<u32>,
}

impl Input {
    fn bind(
        program: &mut Program,
        factor: &TableFactor,
        tokens: &DeclarationTokens<'_>,
        context: &mut super::QueryContext,
        depth: usize,
        eager: bool,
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
            let columns = query
                .fields
                .into_iter()
                .map(|(name, ty)| TableColumn { name, ty })
                .collect();
            return Ok(Self {
                qualifier,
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
        let hint = super::scan_hint(&table, factor, tokens)?;
        let sql = QueryText {
            pretty: format!("`schema`.`{}` AS `{}`", table.name, table.qualifier),
            diagnostic: format!("schema.{} AS {}", table.name, table.qualifier),
        };
        // A derived right input may allocate scans while binding. In that case
        // allocate the named left scan now to preserve SQL construction order.
        let source = if eager {
            JoinSource::Relation {
                id: append_table_scan(program, schema, row, table.name, hint)?,
            }
        } else {
            JoinSource::Table {
                schema,
                name: table.name,
                hint,
            }
        };
        Ok(Self {
            qualifier: table.qualifier,
            source,
            sql,
            columns,
            row,
            warnings: vec![],
            allocated: first..program.table.relations,
        })
    }

    fn scan(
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
            JoinSource::Table { schema, name, hint } => {
                append_table_scan(program, *schema, self.row, name.clone(), hint.clone())
            }
            JoinSource::Relation { id } => Ok(*id),
        }
    }

    fn discard(&self, context: &mut super::QueryContext) {
        context.discarded_join_inputs.extend(self.allocated.clone());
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
            ) => (Some(local_name(q)?.value.to_lowercase()), options),
            _ => {
                let (expr, alias) = projection_item(item)?;
                let p = resolve(fields, expr, tokens)?.project(alias);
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

struct JoinClause<'a> {
    left: &'a TableFactor,
    right: &'a TableFactor,
    kind: JoinKind,
    separator: &'static str,
    on: Option<&'a Expr>,
}

fn join_clause(from: &[TableWithJoins]) -> Result<JoinClause<'_>, Failure> {
    let (left, right, kind, separator, on) = match from {
        [left, right] if left.joins.is_empty() && right.joins.is_empty() => (
            &left.relation,
            &right.relation,
            JoinKind::Inner,
            ",\n",
            None,
        ),
        [TableWithJoins { relation, joins }] => {
            let [join] = joins.as_slice() else {
                return Err(unsupported("expected two join inputs"));
            };
            if join.global {
                return Err(unsupported("global join modifier"));
            }
            let (kind, separator, condition) = match &join.join_operator {
                JoinOperator::Join(JoinConstraint::On(expr))
                | JoinOperator::Inner(JoinConstraint::On(expr)) => {
                    (JoinKind::Inner, "\nINNER JOIN ", Some(expr))
                }
                JoinOperator::Left(JoinConstraint::On(expr))
                | JoinOperator::LeftOuter(JoinConstraint::On(expr)) => {
                    (JoinKind::Left, "\nLEFT JOIN ", Some(expr))
                }
                JoinOperator::Right(JoinConstraint::On(expr))
                | JoinOperator::RightOuter(JoinConstraint::On(expr)) => {
                    (JoinKind::Right, "\nRIGHT JOIN ", Some(expr))
                }
                JoinOperator::FullOuter(JoinConstraint::On(expr)) => {
                    (JoinKind::Full, "\nFULL JOIN ", Some(expr))
                }
                JoinOperator::CrossJoin(JoinConstraint::None) => {
                    (JoinKind::Inner, "\nCROSS JOIN ", None)
                }
                _ => return Err(unsupported("unsupported join kind or constraint")),
            };
            (relation, &join.relation, kind, separator, condition)
        }
        _ => return Err(unsupported("expected two direct join inputs")),
    };
    Ok(JoinClause {
        left,
        right,
        kind,
        separator,
        on,
    })
}

pub(in crate::program) fn bind(
    program: &mut Program,
    select: &Select,
    tokens: &DeclarationTokens<'_>,
    context: &mut super::QueryContext,
    depth: usize,
) -> Result<BoundQuery, Failure> {
    crate::check_select_clauses(select, true)?;
    let sqlparser_064::ast::GroupByExpr::Expressions(groups, _) = &select.group_by else {
        return Err(unsupported(
            "expected ordinary grouping expressions over a join",
        ));
    };
    let JoinClause {
        left,
        right,
        kind,
        separator,
        on,
    } = join_clause(&select.from)?;
    if crate::program::unnest::is_unnest(right) {
        let clause = JoinClause {
            left,
            right,
            kind,
            separator,
            on,
        };
        return unnest::bind(program, select, tokens, context, depth, clause);
    }
    // Calcite normalizes RIGHT to LEFT and projects the original column order.
    let swapped = kind == JoinKind::Right;
    let physical_kind = if swapped { JoinKind::Left } else { kind };
    let right_position = right.span();
    let right_is_derived = matches!(right, TableFactor::Derived { .. });
    let left = Input::bind(program, left, tokens, context, depth, right_is_derived)?;
    let right = Input::bind(program, right, tokens, context, depth, false)?;
    if left.qualifier == right.qualifier {
        return Err(tokens.compilation_error(
            tokens.coordinates(right_position)?,
            format!(
                "Duplicate relation name '{}' in FROM clause",
                right.qualifier
            ),
        ));
    }
    let inputs = if swapped {
        [&right, &left]
    } else {
        [&left, &right]
    };
    let mut fields = Vec::new();
    let mut nullable_types = Default::default();
    for (side, input) in inputs.iter().enumerate() {
        let extend =
            physical_kind == JoinKind::Full || physical_kind == JoinKind::Left && side == 1;
        for column in &input.columns {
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
                qualifier: &input.qualifier,
                index: fields.len(),
                output: ty,
            });
        }
    }
    // A WHERE on a Cartesian product can supply both its join keys and its
    // input filters. Retain the clause spelling for the validated SQL text.
    let optimize = program.context.options.language.optimization_level >= 2;
    let cartesian = optimize && on.is_none() && physical_kind == JoinKind::Inner;
    let selection_expr = select.selection.as_ref();
    let (join_expr, clause) = if cartesian {
        (selection_expr, selection::Clause::Where(physical_kind))
    } else {
        (on, selection::Clause::On(physical_kind))
    };
    let comparisons = |types: &feldera_sql_rel_model::TypeTable| {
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
    let mut aggregate = super::aggregate::BoundAggregate::bind(
        program,
        select,
        groups,
        super::scope::Scope::Join(&sql_fields),
        tokens,
    )?;
    let mut projection = match &mut aggregate {
        Some(aggregate) => std::mem::take(&mut aggregate.projection),
        None if !groups.is_empty()
            || matches!(
                select.distinct,
                Some(sqlparser_064::ast::Distinct::Distinct)
            ) =>
        {
            return Err(unsupported("grouping a join without aggregate calls"));
        }
        None => projection(select, &sql_fields, tokens)?,
    };
    let left_width = inputs[0].columns.len();
    let projected_on = |on: &condition::Condition| {
        (optimize && join_expr.is_some() && !cartesian)
            .then(|| projected::ProjectedCondition::from_on(on, left_width))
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
    } else if empty_input == Some(1)
        && kind == JoinKind::Left
        && reduced == JoinKind::Left
        && selection
            .filters
            .iter()
            .all(|f| f.filters_input() && f.side == 0)
        && aggregate.is_none()
        && projection.iter().all(|p| match p.value {
            ProjectValue::Column(c) => (c.field as usize) < left_width,
            ProjectValue::Call { .. } => false,
            _ => true,
        })
    {
        // With no matches, a LEFT JOIN contributes exactly one row per left
        // row. A project reading only that row can use the scan directly.
        right.discard(context);
        let scan = left.scan(program, false, context)?;
        let input = selection
            .filters
            .iter()
            .fold(scan, |input, filter| filter.attach_to_input(program, input));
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
            filter.attach(program, &mut relations);
        }
        let (relation, row) = if let Some(project) = early_project {
            project.append(
                program,
                relations,
                inputs,
                &fields,
                physical_kind,
                &selection,
            )?
        } else {
            for filter in &selection.filters {
                filter.attach(program, &mut relations);
            }
            let (relation, row) = if let Some(project) = projected_on(&condition) {
                project.append_after_reduction(
                    program,
                    relations,
                    inputs,
                    &fields,
                    physical_kind,
                    reduced,
                )?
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
        let columns = render_projection(&projection, quoted);
        let left = left.sql(quoted);
        let right = right.sql(quoted);
        let mut sql = format!(
            "{} {columns}\nFROM {left}{separator}{right}",
            crate::program::select_keyword(select)
        );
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
    warnings.extend(left.warnings);
    warnings.extend(right.warnings);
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
