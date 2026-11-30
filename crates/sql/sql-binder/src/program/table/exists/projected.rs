//! A projected EXISTS keeps unmatched outer rows. A distinct set of inner
//! keys supplies one non-null marker per match, regardless of duplicates.
use super::{
    super::{
        ProjectionExpression, QueryContext, QueryText, bind_field, bind_projection, filter,
        join::Input, projection_item, render_projection, types::nullable_type,
    },
    correlation::Correlation,
};
use crate::{
    Expr, Failure, Select, check_select_clauses,
    frel::CALCITE,
    program::{
        BoundQuery,
        graph::{self, ProjectInput, ProjectValue},
        projected_row,
        source::DeclarationTokens,
        without_parentheses,
    },
    query_body, unsupported,
};
use feldera_sql_rel_model::{
    expression_objects::ObjectPosition, program::Program, relation_properties::JoinKind,
};
use sqlparser_064::ast::{GroupByExpr, TableFactor};

pub(in crate::program) fn matches(select: &Select) -> bool {
    select.projection.iter().any(|item| {
        projection_item(item)
            .is_ok_and(|(expr, _)| matches!(without_parentheses(expr).0, Expr::Exists { .. }))
    })
}

fn input(select: &Select) -> Result<&TableFactor, Failure> {
    check_select_clauses(select, true)?;
    let [from] = &select.from[..] else {
        return Err(unsupported("expected one input to projected EXISTS"));
    };
    if !from.joins.is_empty()
        || select.distinct.is_some()
        || !matches!(&select.group_by,GroupByExpr::Expressions(keys,_) if keys.is_empty())
    {
        return Err(unsupported(
            "grouping or joining inputs of a projected EXISTS",
        ));
    }
    Ok(&from.relation)
}

pub(in crate::program) fn bind(
    program: &mut Program,
    select: &Select,
    tokens: &DeclarationTokens<'_>,
    context: &mut QueryContext,
    depth: usize,
) -> Result<BoundQuery, Failure> {
    let outer = Input::bind(program, input(select)?, tokens, context, depth, true, false)?;
    let scope = outer.scope();
    let mut relation = outer.scan(program, false, context)?;
    let mut from = QueryText {
        pretty: outer.sql.pretty.clone(),
        diagnostic: outer.sql.diagnostic.clone(),
    };
    if let Some(selection) = &select.selection {
        let predicate = filter::bind_columns(program, selection, scope.spelling(), tokens, |e| {
            scope.bind(e)
        })?;
        let (condition, pretty, diagnostic) = predicate.into_scalar(&mut program.table.type_table);
        relation = graph::append_filter_on(program, relation, outer.row, &condition);
        from.pretty.push_str(&format!("\nWHERE {pretty}"));
        from.diagnostic.push_str(&format!("\nWHERE {diagnostic}"));
    }
    let mut fields: Vec<_> = outer
        .columns
        .iter()
        .map(|c| (c.name.clone(), c.ty))
        .collect();
    let mut warnings = outer.warnings.clone();
    let mut projected = select
        .projection
        .iter()
        .enumerate()
        .map(|(ordinal, item)| {
            let (expr, alias) = projection_item(item)?;
            if matches!(without_parentheses(expr).0, Expr::Exists { .. }) {
                Ok(None)
            } else {
                bind_field(program, expr, alias, scope, tokens, ordinal).map(Some)
            }
        })
        .collect::<Result<Vec<_>, Failure>>()?;
    let single_exists = projected.iter().filter(|item| item.is_none()).count() == 1;
    for (ordinal, item) in select.projection.iter().enumerate() {
        let (expr, alias) = projection_item(item)?;
        let Expr::Exists { subquery, negated } = without_parentheses(expr).0 else {
            continue;
        };
        let inner_select = query_body(subquery)?
            .as_select()
            .ok_or_else(|| unsupported("expected SELECT in projected EXISTS"))?;
        let inner = Input::bind(
            program,
            input(inner_select)?,
            tokens,
            context,
            depth,
            true,
            false,
        )?;
        let local = inner.scope();
        let inner_fields = bind_projection(program, &inner_select.projection, local, tokens)?;
        let selection = inner_select
            .selection
            .as_ref()
            .ok_or_else(|| unsupported("expected a correlated predicate in projected EXISTS"))?;
        let predicate = super::bind_correlated_predicate(program, selection, local, scope, tokens)?;
        let (q, d) = predicate.render();
        let pretty = format!(
            "EXISTS (SELECT {}\nFROM {}\nWHERE {q})",
            render_projection(&inner_fields, true),
            inner.sql.pretty
        );
        let diagnostic = format!(
            "(EXISTS (SELECT {}\nFROM {}\nWHERE {d}))",
            render_projection(&inner_fields, false),
            inner.sql.diagnostic
        );
        let correlation = Correlation::bind(Some(&predicate), &inner.columns)?;
        let mut keys = correlation.outer_keys();
        let source = relation;
        let outer_projection = if single_exists {
            let selected: Vec<_> = projected.iter().flatten().cloned().collect();
            let plan = super::projection::OuterProjection::push(
                program,
                source,
                &outer.columns,
                &selected,
                &mut keys,
            );
            for (field, value) in projected.iter_mut().flatten().zip(&plan.outputs) {
                field.value = value.clone();
            }
            fields.clone_from(&plan.fields);
            relation = plan.relation;
            plan
        } else {
            let mut plan =
                super::projection::OuterProjection::unchanged(source, &outer.columns, &[]);
            plan.fields.clone_from(&fields);
            plan
        };
        let right = match correlation {
            Correlation::Substitution(substitution) => substitution.append(
                program,
                |p| inner.scan(p, false, context),
                inner.row,
                &keys,
                fields.len(),
                super::Use::Projection,
            )?,
            Correlation::Domain(domain) => {
                let scan = inner.scan(program, false, context)?;
                domain.append(
                    program,
                    source,
                    scan,
                    &outer_projection,
                    &keys,
                    super::Use::Projection,
                )?
            }
        };
        let marker_field = fields.len();
        warnings.extend(inner.warnings);
        let mut nullable = Default::default();
        for (name, ty) in right.fields {
            let ty = nullable_type(
                &mut program.table.type_table,
                ty,
                &mut nullable,
                feldera_sql_rel_model::ValidationLimits::default().depth,
            )?;
            fields.push((name, ty));
        }
        let row = projected_row(program, &fields);
        relation = graph::append_join(
            program,
            [relation, right.relation],
            row,
            JoinKind::Left,
            &right.condition,
        )?;
        let marker = ProjectInput {
            field: marker_field as u32,
            ty: fields[marker_field].1,
        };
        if program.context.options.language.optimization_level >= 2 {
            fields.truncate(marker_field + 1);
            let surviving_row = projected_row(program, &fields);
            let columns = fields
                .iter()
                .enumerate()
                .map(|(i, (_, ty))| {
                    ProjectValue::Column(ProjectInput {
                        field: i as u32,
                        ty: *ty,
                    })
                })
                .collect::<Vec<_>>();
            relation = graph::append_project_on(program, relation, row, surviving_row, &columns);
        }
        let value = ProjectValue::Call {
            registry: CALCITE,
            key: if *negated {
                "SqlStdOperatorTable.IS_NULL"
            } else {
                "SqlStdOperatorTable.IS_NOT_NULL"
            },
            arguments: vec![graph::TableOperand::Column(marker)],
            ty: graph::insert_type(&mut program.table.type_table, filter::boolean(false)),
            position: ObjectPosition::Absent {},
        };
        let sql = if *negated {
            (format!("NOT {pretty}"), format!("(NOT {diagnostic})"))
        } else {
            (pretty, diagnostic)
        };
        projected[ordinal] =
            Some(ProjectionExpression::new((value, sql.0, sql.1)).into_field(ordinal, alias));
    }
    let projection: Vec<_> = projected
        .into_iter()
        .map(|field| field.expect("all SELECT items bound"))
        .collect();
    let text = QueryText {
        pretty: format!(
            "SELECT {}\nFROM {}",
            render_projection(&projection, true),
            from.pretty
        ),
        diagnostic: format!(
            "SELECT {}\nFROM {}",
            render_projection(&projection, false),
            from.diagnostic
        ),
    };
    let fields: Vec<_> = projection
        .iter()
        .map(|p| (p.name.clone(), p.value.ty()))
        .collect();
    let result = projected_row(program, &fields);
    let row = program.producers.relations[relation as usize].row;
    let relation = graph::append_project_on(
        program,
        relation,
        row,
        result,
        projection.iter().map(|p| &p.value),
    );
    Ok(BoundQuery {
        relation,
        fields,
        text,
        warnings,
        kind: "SELECT",
        projection_history: Default::default(),
    })
}
