//! Bind the three-argument DATEDIFF call that Calcite retains in projections.

use super::{
    ConstantOperand, graph,
    literal::Cell,
    source::{DeclarationTokens, SqlDisplay},
};
use crate::{Expr, Failure, unsupported};
use feldera_sql_rel_model::{
    expression_objects::ObjectPosition,
    literals::LiteralValue,
    operators::{DateDiffUnit, OperatorObject},
    program::Program,
    relation_metadata::Coordinates,
    source::Origin,
    types::{IntegerWidth, SqlType, TypeKind},
};

pub(super) fn bind(
    program: &mut Program,
    tokens: &DeclarationTokens<'_>,
    arguments: &[&Expr],
    position: Coordinates,
) -> Result<ConstantOperand, Failure> {
    let &[Expr::Identifier(name), start, end] = arguments else {
        return Err(unsupported(
            "DATEDIFF requires a unit and two DATE operands",
        ));
    };
    let unit = DateDiffUnit::parse(&name.value)
        .filter(|_| name.quote_style.is_none())
        .ok_or_else(|| unsupported("unsupported DATEDIFF unit"))?;
    let (kind, value) = unit.literal();
    let unit_ty = graph::insert_type(
        &mut program.table.type_table,
        SqlType {
            kind,
            nullable: false,
            origin: Origin::Absent {},
        },
    );
    let unit_id = graph::append_literal(program, unit_ty, value);
    let mut date = |expr| {
        let cell = Cell::parse(expr)?;
        if !matches!(cell.value, LiteralValue::Date { .. }) {
            return Err(unsupported("DATEDIFF requires DATE literals"));
        }
        let (id, _) = cell.emit(program, tokens, expr)?;
        Ok((id, cell.text.render(false).into_owned()))
    };
    let (start_id, start) = date(start)?;
    let (end_id, end) = date(end)?;
    let ty = graph::insert_type(
        &mut program.table.type_table,
        SqlType {
            kind: TypeKind::Integer {
                width: IntegerWidth::I32,
                signed: true,
            },
            nullable: false,
            origin: Origin::Absent {},
        },
    );
    let root = graph::append_constant_call(
        program,
        OperatorObject::Builtin {
            registry: crate::frel::CALCITE.into(),
            registry_version: "1".into(),
            key: "SqlLibraryOperators.DATEDIFF".into(),
        },
        vec![unit_id, start_id, end_id],
        ty,
        ObjectPosition::user(position),
    );
    let render = |name: &str| format!("DATEDIFF({name}, {start}, {end})");
    let display = match unit {
        DateDiffUnit::Flag(unit) => SqlDisplay::atom(render(unit)),
        DateDiffUnit::Odbc(_) => {
            let name = name.value.to_ascii_lowercase();
            let mut display = SqlDisplay::atom(render(&format!("`{name}`")));
            display.diagnostic = render(&name);
            display
        }
    };
    Ok(ConstantOperand {
        root,
        ty,
        folded: false,
        reduction_changed: false,
        display,
    })
}
