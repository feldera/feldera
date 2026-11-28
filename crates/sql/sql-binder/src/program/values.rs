//! Type literal VALUES rows and bind standalone VALUES queries.
use super::{
    BoundQuery, QueryText,
    graph::{append_literal, append_values, insert_row_fields, insert_type},
    literal::{Cell, CellText},
    literal_type::widen,
};
use crate::{Failure, unsupported};
use feldera_sql_rel_model::{
    TypeId,
    catalog::Name,
    literals::{DecimalRounding, LiteralValue},
    program::Program,
    source::Origin,
    types::{SqlType, TypeKind},
};
use sqlparser_064::ast::Values;
use std::borrow::Cow;

pub(super) fn render<T>(
    rows: &[Vec<T>],
    quoted: bool,
    cell_text: impl Fn(&T) -> Cow<'_, str>,
) -> String {
    let constructor = if quoted { "ROW" } else { "" };
    let rows = rows
        .iter()
        .map(|row| {
            let fields = row.iter().map(&cell_text).collect::<Vec<_>>();
            format!("{constructor}({})", fields.join(", "))
        })
        .collect::<Vec<_>>();
    format!("VALUES {}", rows.join(",\n"))
}

pub(super) struct BoundValues {
    pub relation: u32,
    pub fields: Vec<(Name, TypeId)>,
}

pub(super) fn query(program: &mut Program, values: &Values) -> Result<BoundQuery, Failure> {
    let rows = values
        .rows
        .iter()
        .map(|row| row.iter().map(Cell::parse).collect::<Result<Vec<_>, _>>())
        .collect::<Result<Vec<_>, _>>()?;
    if rows.iter().flatten().any(Cell::needs_non_bmp_wrapper) {
        return Err(unsupported(
            "VALUES contains a literal that requires a runtime constructor",
        ));
    }
    let cells = rows
        .iter()
        .map(|row| row.iter().collect())
        .collect::<Vec<_>>();
    let BoundValues { relation, fields } = bind_literals(program, &cells)?;
    let text = |quoted| render(&rows, quoted, |cell| cell.text.render(quoted));
    Ok(BoundQuery {
        warnings: Vec::new(),
        kind: "VALUES",
        fields,
        relation,
        text: QueryText {
            pretty: text(true),
            diagnostic: text(false),
        },
    })
}

pub(super) fn bind_literals(
    program: &mut Program,
    rows: &[Vec<&Cell>],
) -> Result<BoundValues, Failure> {
    let width = rows.first().map_or(0, Vec::len);
    if width == 0 || rows.iter().any(|row| row.len() != width) {
        return Err(unsupported("VALUES rows must have the same positive width"));
    }
    let mut columns = Vec::with_capacity(width);
    for i in 0..width {
        let mut kind = TypeKind::Null {};
        let mut nullable = false;
        for row in rows {
            let cell = &row[i];
            nullable |= matches!(cell.value, LiteralValue::Null {});
            widen(&mut kind, &cell.kind)?;
        }
        let ty = insert_type(
            &mut program.table.type_table,
            SqlType {
                kind,
                nullable,
                origin: Origin::Absent {},
            },
        );
        columns.push((
            Name {
                name: format!("EXPR${i}"),
                quoted: true,
            },
            ty,
        ));
    }
    let row = insert_row_fields(
        program,
        columns.iter().map(|(name, ty)| (name.name.as_str(), *ty)),
    );
    // A CAST makes Calcite convert VALUES rows to projections before
    // reducing them back to literals. All cells inherit their column's
    // common type, including bare NULL and fields in other columns.
    let has_cast = rows
        .iter()
        .flatten()
        .any(|cell| matches!(cell.text, CellText::CastNull(_)));
    let mut roots = Vec::new();
    for cells in rows {
        for (cell, (_, column_type)) in cells.iter().zip(&columns) {
            let kind = if has_cast
                || matches!(
                    cell.kind,
                    TypeKind::Integer { .. } | TypeKind::Decimal { .. }
                ) {
                &program.table.type_table.types[column_type.0 as usize].kind
            } else {
                &cell.kind
            };
            let is_null = matches!(cell.value, LiteralValue::Null {});
            if !is_null
                && matches!(kind, TypeKind::Integer { signed: false, .. })
                && matches!(cell.kind, TypeKind::Integer { signed: true, .. })
            {
                return Err(unsupported(
                    "signed VALUES literal requires a projected unsigned cast",
                ));
            }
            let value = if let TypeKind::Decimal { scale, .. } = kind
                && !is_null
            {
                let decimal = cell
                    .value
                    .as_exact_decimal()
                    .ok_or_else(|| unsupported("non-numeric decimal VALUES element"))?;
                LiteralValue::Decimal {
                    value: decimal
                        .at_sql_scale(*scale, DecimalRounding::HalfUp)
                        .ok_or_else(|| {
                            unsupported("decimal VALUES element exceeds its common type")
                        })?,
                }
            } else {
                cell.value.clone()
            };
            let ty = SqlType {
                kind: kind.clone(),
                nullable: is_null,
                origin: Origin::Absent {},
            };
            let ty = insert_type(&mut program.table.type_table, ty);
            roots.push(append_literal(program, ty, value));
        }
    }
    let relation = append_values(program, row, rows.len() as u32, roots)?;
    Ok(BoundValues {
        relation,
        fields: columns,
    })
}
