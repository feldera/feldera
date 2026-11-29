//! Bind literal operands of text functions evaluated by the runtime.

use super::{
    ConstantOperand, graph,
    literal::{Cell, temporal},
    source::{DeclarationTokens, SqlDisplay},
};
use crate::{Expr, Failure, unsupported};
use feldera_sql_rel_model::{
    expression_objects::ObjectPosition, literals::LiteralValue, operators::OperatorObject,
    operators::TextFunction, program::Program, relation_metadata::Coordinates, types::TypeKind,
};

/// Calcite keeps the unresolved function spelling when it wraps a Unicode literal.
pub(super) fn display_name(name: &str, wrapped: bool, quoted: bool) -> std::borrow::Cow<'_, str> {
    if wrapped {
        let name = name.to_ascii_lowercase();
        if quoted {
            format!("`{name}`").into()
        } else {
            name.into()
        }
    } else {
        name.into()
    }
}

pub(super) enum Syntax<'a> {
    Function(&'a TextFunction),
    RlikePredicate { negated: bool },
}

pub(super) fn bind(
    program: &mut Program,
    syntax: Syntax<'_>,
    arguments: &[&Expr],
    tokens: &DeclarationTokens<'_>,
    position: Coordinates,
    fold: bool,
) -> Result<ConstantOperand, Failure> {
    let function = match syntax {
        Syntax::Function(f) => f,
        Syntax::RlikePredicate { .. } => &TextFunction::RLIKE,
    };
    let mut cells = arguments
        .iter()
        .map(|arg| Cell::parse(arg))
        .collect::<Result<Vec<_>, _>>()?;
    if matches!(syntax, Syntax::RlikePredicate { .. })
        && let [input, pattern] = cells.as_slice()
        && input.kind.has_different_charset(&pattern.kind)
    {
        return Err(tokens.compilation_error(
            position,
            format!(
                "Operands {}, {} not comparable to each other",
                input.text.render(false),
                pattern.text.render(false),
            ),
        ));
    }
    let wrapped = cells.iter().any(Cell::needs_non_bmp_wrapper);
    let mut cast = None;
    let mut reduction_changed = false;
    let mut runtime_cast = None;
    if let [_, value] = cells.as_mut_slice()
        && let Some((kind, name)) = function.format_input()
        && matches!(value.kind, TypeKind::Character { .. })
    {
        let optimized = program.context.options.language.optimization_level >= 2;
        let evaluated = match &value.value {
            LiteralValue::Null {} => Some(LiteralValue::Null {}),
            LiteralValue::Character { value: text } => {
                // DATE participates in project-wide reduction. TIME and
                // TIMESTAMP also simplify independently at level 2.
                let in_batch = matches!(kind, TypeKind::Date {});
                let folded =
                    temporal::coerce_text(&kind, text, if in_batch { fold } else { optimized });
                reduction_changed = in_batch && folded.is_some();
                folded
            }
            _ => return Err(unsupported("expected a character literal")),
        };
        if let Some(literal) = evaluated {
            value.value = literal;
            value.kind = kind;
        } else {
            runtime_cast = Some(kind);
        }
        cast = Some(name);
    }
    let mut operands = Vec::with_capacity(arguments.len());
    let mut types = Vec::with_capacity(arguments.len());
    for (index, (cell, expr)) in cells.iter_mut().zip(arguments).enumerate() {
        // The infix operator infers an unknown pattern from the validated left
        // operand, including the VARCHAR wrapper for a supplementary character.
        if matches!(syntax, Syntax::RlikePredicate { .. })
            && index == 1
            && matches!(cell.kind, TypeKind::Null {})
        {
            let input: feldera_sql_rel_model::TypeId = types[0];
            cell.kind = program.table.type_table.types[input.0 as usize]
                .kind
                .clone();
        }
        let (mut root, mut ty) = cell.emit(program, tokens, expr)?;
        if index == 1
            && let Some(kind) = runtime_cast.take()
        {
            let mut target = program.table.type_table.types[ty.0 as usize].clone();
            target.kind = kind;
            ty = graph::insert_type(&mut program.table.type_table, target);
            root = graph::append_constant_call(
                program,
                OperatorObject::Builtin {
                    registry: crate::frel::CALCITE.into(),
                    registry_version: "1".into(),
                    key: "SqlStdOperatorTable.CAST".into(),
                },
                vec![root],
                ty,
                tokens.implicit_cast_position(expr)?,
            );
        }
        operands.push(root);
        types.push(ty);
    }
    let types = types
        .iter()
        .map(|ty| &program.table.type_table.types[ty.0 as usize])
        .collect::<Vec<_>>();
    let result = function
        .result(&types)
        .ok_or_else(|| unsupported(format!("unsupported {} signature", function.sql_name)))?;
    let ty = graph::insert_type(&mut program.table.type_table, result);
    let position = ObjectPosition::user(position);
    let mut root =
        graph::append_constant_call(program, function.operator(), operands, ty, position.clone());
    if matches!(syntax, Syntax::RlikePredicate { negated: true }) {
        root = graph::append_constant_call(
            program,
            OperatorObject::Builtin {
                registry: crate::frel::CALCITE.into(),
                registry_version: "1".into(),
                key: "SqlStdOperatorTable.NOT".into(),
            },
            vec![root],
            ty,
            position,
        );
    }
    let render = |quoted| {
        if let Syntax::RlikePredicate { negated } = syntax {
            let op = if negated { "NOT RLIKE" } else { "RLIKE" };
            return format!(
                "{} {op} {}",
                cells[0].text.render(quoted),
                cells[1].text.render(quoted)
            );
        }
        let name = display_name(function.sql_name, wrapped, quoted);
        let operands = cells
            .iter()
            .enumerate()
            .map(|(index, cell)| {
                let text = cell.text.render(quoted);
                match (cast.filter(|_| !wrapped), index) {
                    (Some(target), 1) => format!("CAST({text} AS {target})"),
                    (Some(_), 0) if matches!(cell.kind, TypeKind::Null {}) => {
                        if quoted {
                            "CAST(NULL AS VARCHAR CHARACTER SET `UTF-8`)".into()
                        } else {
                            "CAST(NULL AS VARCHAR)".into()
                        }
                    }
                    _ => text.into_owned(),
                }
            })
            .collect::<Vec<_>>();
        format!("{name}({})", operands.join(", "))
    };
    let mut display = SqlDisplay::atom(render(true));
    display.diagnostic = if matches!(syntax, Syntax::RlikePredicate { .. })
        || function.sql_name == "RLIKE" && !wrapped
    {
        format!("({})", render(false))
    } else {
        render(false)
    };
    Ok(ConstantOperand {
        root,
        ty,
        folded: false,
        reduction_changed,
        display,
    })
}

/// A failed constant DATE coercion keeps the other executor expressions
/// in the same projection unreduced. Wrapped literals are runtime operands.
pub(super) fn date_fold_fails(expr: &Expr) -> bool {
    let Expr::Function(call) = super::without_parentheses(expr).0 else {
        return false;
    };
    let Ok((name, args)) = crate::scalar_args(call) else {
        return false;
    };
    let [_, value] = args.as_slice() else {
        return false;
    };
    if !name.eq_ignore_ascii_case("FORMAT_DATE") {
        return false;
    }
    let Ok(cell) = Cell::parse(value) else {
        return false;
    };
    matches!(&cell.value, LiteralValue::Character { value }
        if !cell.needs_non_bmp_wrapper() && temporal::coerce_text(&TypeKind::Date {}, value, true).is_none())
}
