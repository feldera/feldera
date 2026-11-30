//! A lateral UNNEST expands each input row while retaining its columns.
use super::{
    BoundQuery, DeclarationTokens, Failure, Field, Input, Program, QueryText, Select, TableColumn,
    chain::JoinClause,
};
use crate::program::{
    graph, projected_row,
    unnest::{Source, from_sql},
};
use crate::{Expr, Value, unsupported};
use feldera_sql_rel_model::relation_properties::JoinKind;
use sqlparser_064::ast::GroupByExpr;

pub(super) fn bind(
    program: &mut Program,
    select: &Select,
    tokens: &DeclarationTokens,
    context: &mut super::super::QueryContext,
    left: Input,
    clause: &JoinClause<'_>,
) -> Result<BoundQuery, Failure> {
    if clause.kind != JoinKind::Inner
        || clause.on.is_some_and(|e| !matches!(crate::program::without_parentheses(e).0, Expr::Value(v) if matches!(v.value, Value::Boolean(true))))
        || select.distinct.is_some() || select.selection.is_some()
        || !matches!(&select.group_by, GroupByExpr::Expressions(keys,_) if keys.is_empty()) {
        return Err(unsupported("expected an inner UNNEST without filtering or grouping"));
    }
    let [(left_name, _)] = left.qualifiers.as_slice() else {
        return Err(unsupported("UNNEST over a join chain"));
    };
    let source = Source::parse(clause.right)?;
    let scope = super::super::ColumnReferences::validated(&left.columns, left_name);
    let (collection, pretty, diagnostic) =
        super::super::bind_operand(program, source.collection, scope, tokens)?.expression;
    let layout = source.fields(program, collection.ty())?;
    let qualifier = &layout.table.0.name;
    if qualifier == left_name {
        return Err(unsupported("duplicate relation name in UNNEST join"));
    }
    let right: Vec<_> = layout
        .names
        .iter()
        .zip(&layout.columns)
        .map(|((name, _), (_, ty))| TableColumn {
            name: name.clone(),
            ty: *ty,
        })
        .collect();
    let fields: Vec<_> = left
        .columns
        .iter()
        .map(|c| (c, left_name))
        .chain(right.iter().map(|c| (c, qualifier)))
        .enumerate()
        .map(|(index, (column, qualifier))| Field {
            index,
            column,
            qualifier,
            output: column.ty,
        })
        .collect();
    let mut projection = super::projection(program, select, &fields, tokens)?;
    let render = |quoted, argument| {
        let columns = super::render_projection(&projection, quoted);
        let right = from_sql(
            quoted,
            argument,
            source.ordinality,
            source.alias,
            &layout.table,
            &layout.names,
        );
        let on = if clause.on.is_some() { " ON TRUE" } else { "" };
        format!(
            "{} {columns}\nFROM {}{}{right}{on}",
            crate::program::select_keyword(select),
            left.sql(quoted),
            clause.separator
        )
    };
    let text = QueryText {
        pretty: render(true, &pretty),
        diagnostic: render(false, &diagnostic),
    };
    // The physical element of an array keeps the source field name. The SQL
    // alias only names the field in the enclosing SELECT scope.
    let mut input = left.scan(program, false, context)?;
    let mut row_fields: Vec<_> = left
        .columns
        .iter()
        .map(|c| (c.name.name.clone(), c.ty))
        .collect();
    let index = match collection {
        graph::ProjectValue::Column(c) => c.field,
        value => {
            // Calcite evaluates the collection once, then passes it through the
            // flat map alongside the visible left row. Hide it in the SELECT.
            let index = row_fields.len() as u32;
            let mut values: Vec<_> = row_fields
                .iter()
                .enumerate()
                .map(|(field, (_, ty))| {
                    graph::ProjectValue::Column(graph::ProjectInput {
                        field: field as u32,
                        ty: *ty,
                    })
                })
                .collect();
            row_fields.push((format!("$f{index}"), value.ty()));
            let row = graph::insert_row_fields(
                program,
                row_fields.iter().map(|(n, ty)| (n.as_str(), *ty)),
            );
            values.push(value);
            input = graph::append_project_on(program, input, left.row, row, &values);
            for field in &mut projection {
                field.value.visit_columns(&mut |c| {
                    if c.field >= index {
                        c.field += 1;
                    }
                });
            }
            index
        }
    };
    let retained = row_fields.len() as u32;
    let collection_name = row_fields[index as usize].0.clone();
    row_fields.extend(layout.columns.iter().map(|&(name, ty)| {
        (
            if name == "EXPR$0" {
                collection_name.clone()
            } else {
                name.into()
            },
            ty,
        )
    }));
    let physical_width = row_fields.len();
    let row = graph::insert_row_fields(program, row_fields);
    let mut relation =
        graph::append_uncollect(program, input, row, source.ordinality, 0..retained, index);
    let output: Vec<_> = projection
        .iter()
        .map(|p| (p.name.clone(), p.value.ty()))
        .collect();
    if !super::identity_projection(physical_width, &projection) {
        let result = projected_row(program, &output);
        relation = graph::append_project_on(
            program,
            relation,
            row,
            result,
            projection.iter().map(|p| &p.value),
        );
    }
    Ok(BoundQuery {
        relation,
        fields: output,
        text,
        warnings: left.warnings,
        kind: "SELECT",
        projection_history: Default::default(),
    })
}
