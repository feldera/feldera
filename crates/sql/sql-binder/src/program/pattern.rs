//! Bind constant LIKE predicates and preserve their validated SQL spelling.

use super::{
    ConstantOperand, graph,
    literal::Cell,
    source::{DeclarationTokens, SqlDisplay},
};
use crate::{Expr, Failure, unsupported};
use feldera_fold_probe::LikeOperator;
use feldera_sql_rel_model::{
    expression_objects::ObjectPosition,
    literals::LiteralValue,
    operators::OperatorObject,
    program::Program,
    source::Origin,
    types::{SqlType, TypeKind},
};

pub(super) fn bind(
    program: &mut Program,
    expression: &Expr,
    tokens: &DeclarationTokens<'_>,
    enclosing: usize,
    fold: bool,
) -> Result<Option<ConstantOperand>, Failure> {
    let (operator, negated, text, pattern, escape) = match expression {
        Expr::Like {
            negated,
            any: false,
            expr,
            pattern,
            escape_char,
        } => (LikeOperator::Like, *negated, expr, pattern, escape_char),
        Expr::ILike {
            negated,
            any: false,
            expr,
            pattern,
            escape_char,
        } => (LikeOperator::ILike, *negated, expr, pattern, escape_char),
        _ => return Ok(None),
    };
    let last = escape.as_deref().unwrap_or(pattern);
    let position = || tokens.infix_literal_position(text, last, enclosing);
    let expressions = [text.as_ref(), pattern.as_ref()]
        .into_iter()
        .chain(escape.as_deref());
    let text = Cell::parse(text)?;
    let pattern = Cell::parse(pattern)?;
    let escape = escape.as_deref().map(Cell::parse).transpose()?;
    let operands = || [&text, &pattern].into_iter().chain(&escape);
    {
        let mut charsets = operands().filter_map(|cell| cell.kind.charset());
        if let Some(first) = charsets.next()
            && charsets.any(|next| next != first)
        {
            let args = operands()
                .map(|cell| cell.text.render(false))
                .collect::<Vec<_>>()
                .join(", ");
            return Err(tokens.compilation_error(
                position()?,
                format!("Operands {args} not comparable to each other"),
            ));
        }
    }
    let render = |quoted| {
        let mut sql = format!(
            "{} {}{} {}",
            text.text.render(quoted),
            if negated { "NOT " } else { "" },
            operator.sql(),
            pattern.text.render(quoted)
        );
        if let Some(escape) = &escape {
            sql.push_str(" ESCAPE ");
            sql.push_str(&escape.text.render(quoted));
        }
        sql
    };
    let mut display = SqlDisplay::atom(render(true));
    display.diagnostic = format!("({})", render(false));
    let nullable = operands().any(|cell| matches!(cell.value, LiteralValue::Null {}));
    let ty = graph::insert_type(
        &mut program.table.type_table,
        SqlType {
            kind: TypeKind::Boolean {},
            nullable,
            origin: Origin::Absent {},
        },
    );
    let root = if fold {
        let value = fold_literals(operator, negated, &text, &pattern, escape.as_ref())?;
        graph::append_literal(program, ty, value)
    } else {
        let position = ObjectPosition::user(position()?);
        let call = |key: &str| OperatorObject::Builtin {
            registry: crate::frel::CALCITE.into(),
            registry_version: "1".into(),
            key: key.into(),
        };
        let mut args = Vec::with_capacity(if escape.is_some() { 3 } else { 2 });
        let mut input_kind = TypeKind::Null {};
        for (cell, expr) in [text, pattern].into_iter().chain(escape).zip(expressions) {
            let mut cell = cell;
            if matches!(cell.kind, TypeKind::Null {}) {
                // Calcite infers unknown trailing arguments from the input.
                cell.kind = input_kind.clone();
            }
            if !matches!(cell.kind, TypeKind::Null {} | TypeKind::Character { .. }) {
                return Err(unsupported("expected a character operand in LIKE"));
            }
            let (root, arg_type) = cell.emit(program, tokens, expr)?;
            if args.is_empty() {
                input_kind = program.table.type_table.types[arg_type.0 as usize]
                    .kind
                    .clone();
            }
            args.push(root);
        }
        let key = match operator {
            LikeOperator::Like => "SqlStdOperatorTable.LIKE",
            LikeOperator::ILike => "SqlLibraryOperators.ILIKE",
        };
        let predicate = graph::append_constant_call(program, call(key), args, ty, position.clone());
        if negated {
            graph::append_constant_call(
                program,
                call("SqlStdOperatorTable.NOT"),
                vec![predicate],
                ty,
                position,
            )
        } else {
            predicate
        }
    };
    Ok(Some(ConstantOperand {
        root,
        ty,
        display,
        folded: fold,
        reduction_changed: fold,
    }))
}

fn fold_literals(
    operator: LikeOperator,
    negated: bool,
    text: &Cell,
    pattern: &Cell,
    escape: Option<&Cell>,
) -> Result<LiteralValue, Failure> {
    let text = character(text)?;
    let pattern = character(pattern)?;
    let escape = escape.map(character).transpose()?;
    let (Some(text), Some(pattern)) = (text, pattern) else {
        return Ok(LiteralValue::Null {});
    };
    if escape == Some(None) {
        return Ok(LiteralValue::Null {});
    }
    let matched = operator
        .matches(text, pattern, escape.flatten())
        .map_err(|error| unsupported(format!("cannot fold {}: {error:?}", operator.sql())))?;
    Ok(LiteralValue::Boolean {
        value: matched != negated,
    })
}

fn character(cell: &Cell) -> Result<Option<&str>, Failure> {
    match (&cell.value, &cell.kind) {
        (LiteralValue::Character { value }, TypeKind::Character { .. })
            if !cell.needs_non_bmp_wrapper() =>
        {
            Ok(Some(value))
        }
        (LiteralValue::Null {}, TypeKind::Null {} | TypeKind::Character { .. }) => Ok(None),
        _ => Err(unsupported(
            "LIKE operand requires a runtime expression or coercion",
        )),
    }
}
