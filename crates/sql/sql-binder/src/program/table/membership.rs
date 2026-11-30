//! Lower a positive IN predicate in WHERE to an equijoin. Grouping the right
//! input on its key prevents duplicate matches from multiplying the left row.
use super::{
    BoundQuery, ColumnReferences, DeclarationTokens, Failure, Program, QueryText, TableColumn,
    filter,
};
use crate::{
    Expr, Select, TableInput,
    frel::CALCITE,
    program::{
        graph::{self, ProjectInput, ProjectValue},
        projected_row, without_parentheses,
    },
    unsupported,
};
use feldera_sql_rel_model::{expression_objects::ObjectPosition, relation_properties::JoinKind};
use sqlparser_064::ast::{BinaryOperator, GroupByExpr, InTarget};

pub(super) fn contains(expr: &Expr) -> bool {
    match without_parentheses(expr).0 {
        Expr::In {
            target: InTarget::Subquery(_),
            negated: false,
            global: false,
            ..
        } => true,
        Expr::BinaryOp {
            left,
            op: BinaryOperator::And,
            right,
        } => contains(left) || contains(right),
        _ => false,
    }
}

pub(super) struct FilteredInput {
    pub relation: u32,
    sql: QueryText,
    pub warnings: Vec<feldera_sql_rel_model::diagnostics::FrontendWarning>,
}
impl FilteredInput {
    pub fn text(&self) -> (&str, &str) {
        (&self.sql.pretty, &self.sql.diagnostic)
    }
}

pub(super) fn bind(
    program: &mut Program,
    select: &Select,
    table: &TableInput,
    schema: u32,
    columns: &[TableColumn],
    tokens: &DeclarationTokens,
    (names, depth): (&mut super::QueryContext, usize),
) -> Result<FilteredInput, Failure> {
    let selection = select
        .selection
        .as_ref()
        .ok_or_else(|| unsupported("missing membership predicate"))?;
    let scope = ColumnReferences::validated(columns, &table.qualifier);
    let left_fields: Vec<_> = columns.iter().map(|c| (c.name.clone(), c.ty)).collect();
    let row = projected_row(program, &left_fields);
    let mut left = super::append_table_scan(
        program,
        schema,
        row,
        super::scan_hint(
            &program.catalog.schemas[schema as usize].name.name,
            &select.from[0].relation,
            tokens,
        )?,
    )?;
    let mut filters = Vec::new();
    let mut right_inputs = Vec::new();
    let sql = filter::render_terms(selection, &BinaryOperator::And, 0, &mut |term| {
        if let Expr::In {
            expr,
            target: InTarget::Subquery(query),
            negated: false,
            global: false,
        } = without_parentheses(term).0
        {
            let (key, q, d) = scope.bind(expr)?;
            let right = if let Some(rhs) = query
                .body
                .as_select()
                .filter(|s| crate::program::unnest::is_input(s))
            {
                crate::query_body(query)?;
                crate::program::unnest::bind_as(program, rhs, tokens, &names.types, Some(key.ty))?
            } else {
                crate::program::bind_query(program, query, tokens, names, depth + 1)?
            };
            let text = QueryText {
                pretty: format!("{q} IN ({})", right.text.pretty),
                diagnostic: format!("({d} IN ({}))", right.text.diagnostic),
            };
            right_inputs.push((key, right));
            Ok(text)
        } else {
            let predicate =
                filter::bind_columns(program, term, scope.spelling(), tokens, |expr| {
                    scope.bind(expr)
                })?;
            let (v, q, d) = predicate.into_scalar(&mut program.table.type_table);
            filters.push(v);
            Ok(QueryText {
                pretty: q,
                diagnostic: d,
            })
        }
    })?;
    if !filters.is_empty() {
        let value = filter::conjunction::compose(&mut program.table.type_table, filters);
        left = graph::append_filter_on(program, left, row, &value);
    }
    let mut warnings = Vec::new();
    for (key, right) in right_inputs {
        warnings.extend(right.warnings);
        let [(right_name, right_type)] = right.fields.as_slice() else {
            return Err(unsupported("IN subquery requires one column"));
        };
        let right_row = program.producers.relations[right.relation as usize].row;
        let right = if graph::groups_are_unique(program, right.relation, [0].into()) {
            right.relation
        } else {
            graph::append_aggregate_on(
                program,
                right.relation,
                right_row,
                right_row,
                vec![0],
                vec![],
            )
        };
        let types = &mut program.table.type_table;
        if types.types[key.ty.0 as usize].kind != types.types[right_type.0 as usize].kind {
            return Err(unsupported(
                "IN subquery requires compatible comparison types",
            ));
        }
        let nullable =
            types.types[key.ty.0 as usize].nullable || types.types[right_type.0 as usize].nullable;
        let condition = ProjectValue::Call {
            registry: CALCITE,
            key: "SqlStdOperatorTable.EQUALS",
            arguments: vec![
                graph::TableOperand::Column(key),
                graph::TableOperand::Column(ProjectInput {
                    field: columns.len() as u32,
                    ty: *right_type,
                }),
            ],
            ty: graph::insert_type(types, filter::boolean(nullable)),
            position: ObjectPosition::Absent {},
        };
        let mut joined_fields = left_fields.clone();
        joined_fields.push((right_name.clone(), *right_type));
        let joined_row = projected_row(program, &joined_fields);
        let joined = graph::append_join(
            program,
            [left, right],
            joined_row,
            JoinKind::Inner,
            &condition,
        )?;
        let project: Vec<_> = columns
            .iter()
            .enumerate()
            .map(|(index, column)| {
                ProjectValue::Column(ProjectInput {
                    field: index as u32,
                    ty: column.ty,
                })
            })
            .collect();
        left = graph::append_project_on(program, joined, joined_row, row, &project);
    }
    Ok(FilteredInput {
        relation: left,
        sql,
        warnings,
    })
}

pub(super) fn project(
    program: &mut Program,
    select: &Select,
    tokens: &DeclarationTokens,
    names: &mut super::QueryContext,
    depth: usize,
    casts: Option<&[super::sets::widen::ColumnCast]>,
) -> Result<BoundQuery, Failure> {
    if !matches!(&select.group_by,GroupByExpr::Expressions(g,_) if g.is_empty())
        || select.distinct.is_some()
    {
        return Err(unsupported(
            "grouping a membership result requires aggregate binding",
        ));
    }
    let (table, schema, columns) = super::resolve_table(program, select)?;
    let input = bind(
        program,
        select,
        &table,
        schema,
        &columns,
        tokens,
        (names, depth),
    )?;
    let mut relation = input.relation;
    let scope = ColumnReferences::validated(&columns, &table.qualifier);
    let mut projection = super::bind_projection(program, &select.projection, scope, tokens)?;
    if let Some(casts) = casts {
        super::sets::widen::apply(program, &mut projection, casts, tokens, true)?;
    }
    let output: Vec<_> = projection
        .iter()
        .map(|p| (p.name.clone(), p.value.ty()))
        .collect();
    if !super::identity_projection(columns.len(), &projection) {
        let row = projected_row(program, &output);
        relation = super::subquery::merge_projection(
            program,
            relation,
            row,
            &projection,
            names,
            &mut Default::default(),
        )?;
    }
    let text = super::render_table_query(select, &table, scope, &projection, Some(input.text()))?;
    let mut warnings =
        crate::program::equality::comparisons(select, &program.table.type_table, tokens, |expr| {
            scope.column_type(expr)
        })?;
    warnings.extend(input.warnings);
    Ok(BoundQuery {
        relation,
        text,
        fields: output,
        projection_history: Default::default(),
        kind: "SELECT",
        warnings,
    })
}
