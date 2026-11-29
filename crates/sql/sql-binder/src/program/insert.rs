//! Bind a literal INSERT source independently of its destination. Calcite
//! widens integer literals to their VALUES column type, but retains the
//! individual widths of character and binary literals and the type of NULL.

mod value;

use super::{
    StatementText, append_boundary,
    graph::{append_project, insert_row_fields},
    literal::Cell,
    source::DeclarationTokens,
};
use crate::{Failure, SetExpr, local_name, query_body, unsupported};
use feldera_sql_rel_model::{
    catalog::Name,
    literal_insert,
    program::Program,
    statements::{Statement, TargetColumn},
};
use sqlparser_064::ast::{Insert, TableObject};
use value::InsertValue;

pub(super) fn bind(
    program: &mut Program,
    insert: &Insert,
    tokens: &DeclarationTokens<'_>,
) -> Result<(), Failure> {
    let TableObject::TableName(target) = &insert.table else {
        return Err(unsupported("expected a plain INSERT target"));
    };
    let name = Name {
        name: local_name(target)?.value.to_lowercase(),
        quoted: false,
    };
    let columns = insert
        .columns
        .iter()
        .map(|column| {
            let ident = local_name(column)?;
            let name = ident.value.to_lowercase();
            Ok(TargetColumn {
                display_name: name.clone(),
                name: Name {
                    name,
                    quoted: false,
                },
                position: tokens.coordinates(ident.span)?,
            })
        })
        .collect::<Result<Vec<_>, Failure>>()?;
    let query = insert
        .source
        .as_deref()
        .ok_or_else(|| unsupported("missing INSERT source"))?;
    super::literal::check_string_literals(query, tokens)?;
    let SetExpr::Values(values) = query_body(query)? else {
        return Err(unsupported("expected INSERT INTO ... VALUES"));
    };
    let mut position = tokens.range()?;
    let mut rows = Vec::with_capacity(values.rows.len());
    for row in &values.rows {
        rows.push(
            row.iter()
                .map(InsertValue::parse)
                .collect::<Result<Vec<_>, _>>()?,
        );
    }
    let literals: Option<Vec<Vec<&Cell>>> = rows
        .iter()
        .map(|row| row.iter().map(InsertValue::literal).collect())
        .collect();
    let relation = if let Some(literals) = literals {
        super::values::bind_literals(program, &literals)?
    } else {
        let [cells] = rows.as_slice() else {
            return Err(unsupported(
                "multirow INSERT with projected values requires a union",
            ));
        };
        let mut fields = Vec::with_capacity(cells.len());
        let mut roots = Vec::with_capacity(cells.len());
        for (i, (cell, expr)) in cells.iter().zip(values.rows[0].iter()).enumerate() {
            // An INSERT includes the range of its VALUES operands, including
            // constructors that Calcite parsed from the start of a quoted string.
            if matches!(expr, crate::Expr::Array(array) if array.quoted_spans.is_some()) {
                position.cover(&tokens.scalar_array_position(expr, 0)?);
            }
            let (root, ty) = cell.emit(program, tokens, expr)?;
            fields.push((format!("EXPR${i}"), ty));
            roots.push(root);
        }
        let row = insert_row_fields(
            program,
            fields.iter().map(|(name, ty)| (name.as_str(), *ty)),
        );
        let relation = program.table.relations;
        append_project(program, row, roots)?;
        relation
    };
    let columns = (!columns.is_empty()).then_some(columns);
    literal_insert::validate(
        program,
        &program.statements,
        &name,
        columns.as_deref(),
        relation,
    )
    .map_err(unsupported)?;
    let render = |quoted: bool| {
        let ident = |text: &str| {
            if quoted {
                format!("`{text}`")
            } else {
                text.to_owned()
            }
        };
        let mut header = format!("INSERT INTO {}", ident(&name.name));
        if let Some(columns) = &columns {
            let names = columns
                .iter()
                .map(|c| ident(&c.name.name))
                .collect::<Vec<_>>();
            header.push_str(&format!(" ({})", names.join(", ")));
        }
        let values = super::values::render(&rows, quoted, |cell| cell.render(quoted));
        format!("{header}\n{values}")
    };
    let text = StatementText {
        position,
        pretty: render(true),
        diagnostic: render(false),
    };
    append_boundary(program, &text);
    program.producers.roots.push(relation);
    program.statements.push(Statement::ModifyTable {
        source: text.source("INSERT"),
        name,
        insert: true,
        relation: Some(relation),
        columns,
    });
    Ok(())
}
