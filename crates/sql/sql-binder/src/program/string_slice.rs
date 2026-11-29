//! Bind character and binary slices and fold their literal operands.

mod substr;
mod table;
pub(super) use table::evaluate_known;

use super::{
    ConstantOperand, graph,
    literal::{Cell, CellText},
    source::{DeclarationTokens, SqlDisplay},
};
use crate::{Expr, Failure, unsupported};
use feldera_fold_probe::StringSlice as SliceBounds;
use feldera_sql_rel_model::{
    expression_objects::ObjectPosition,
    literals::LiteralValue,
    operators::{OperatorObject, StringSlice},
    program::Program,
    relation_metadata::Coordinates,
    source::Origin,
    types::{IntegerWidth, Precision, SqlType, TypeKind},
};

use sqlparser_064::{
    ast::{CastKind, Spanned},
    keywords::Keyword,
    tokenizer::Span,
};

pub(super) struct SliceSyntax<'a> {
    name: &'static str,
    args: Vec<&'a Expr>,
    function_name: Option<Span>,
}

impl<'a> SliceSyntax<'a> {
    pub(super) fn parse(expr: &'a Expr) -> Option<Self> {
        match expr {
            Expr::Substring {
                expr,
                substring_from: Some(start),
                substring_for,
                shorthand,
                ..
            } => {
                let mut args = vec![expr.as_ref(), start.as_ref()];
                args.extend(substring_for.as_deref());
                Some(Self {
                    name: if *shorthand { "SUBSTR" } else { "SUBSTRING" },
                    args,
                    function_name: None,
                })
            }
            Expr::Function(call) => {
                let (name, args) = crate::scalar_args(call).ok()?;
                let name = if name.eq_ignore_ascii_case("SUBSTR") {
                    "SUBSTR"
                } else {
                    StringSlice::named(&name.to_ascii_uppercase())?.name()
                };
                Some(Self {
                    name,
                    args,
                    function_name: Some(call.name.span()),
                })
            }
            _ => None,
        }
    }

    fn position(
        &self,
        tokens: &DeclarationTokens,
        enclosing: usize,
    ) -> Result<Coordinates, Failure> {
        let keyword = match self.function_name {
            Some(name) => name,
            None => tokens
                .prefix_keyword(self.args[0].span(), &[Keyword::SUBSTRING, Keyword::SUBSTR])?,
        };
        tokens.call_position(keyword, enclosing)
    }
}

#[derive(Clone, Copy)]
enum Length {
    Omitted,
    Null,
    Count(i64),
}

impl Length {
    fn from_operand(cell: Option<&Cell>) -> Result<Self, Failure> {
        match cell {
            Some(cell) => Ok(index_value(cell)?.map_or(Self::Null, Self::Count)),
            None => Ok(Self::Omitted),
        }
    }
}

pub(super) fn bind(
    program: &mut Program,
    syntax: SliceSyntax,
    tokens: &DeclarationTokens<'_>,
    enclosing: usize,
    fold: bool,
) -> Result<ConstantOperand, Failure> {
    let args = &syntax.args;
    let name = syntax.name;
    let cells = operands(args)?;
    let wrapped = cells.first().is_some_and(Cell::needs_non_bmp_wrapper);
    let failed = fold_fails_for_operands(name, &cells);
    if !fold || wrapped || failed {
        if name == "SUBSTR" {
            return substr::expand(
                program,
                args,
                &cells,
                tokens,
                syntax.position(tokens, enclosing)?,
                fold && !failed,
            );
        }
        return retained(
            program,
            name,
            args,
            &cells,
            tokens,
            syntax.position(tokens, enclosing)?,
        );
    }
    let (input, start, length) = match cells.as_slice() {
        [input, start] => (input, start, None),
        [input, start, length] if matches!(name, "SUBSTR" | "SUBSTRING") => {
            (input, start, Some(length))
        }
        _ => {
            return Err(unsupported(
                "expected a string, index and optional substring length",
            ));
        }
    };
    let mut kind = input.kind.clone();
    match &mut kind {
        TypeKind::Character { fixed, .. } | TypeKind::Binary { fixed, .. } => *fixed = false,
        TypeKind::Null {} => {}
        _ => return Err(unsupported("expected a character or binary slice operand")),
    }
    if name == "SUBSTR" && matches!(start.kind, TypeKind::Null {}) {
        return Err(unsupported("SUBSTR requires a typed start index"));
    }
    let wide_start = matches!(
        start.kind,
        TypeKind::Integer {
            width: IntegerWidth::I64,
            ..
        }
    );
    let start = index_value(start)?;
    let length = Length::from_operand(length)?;
    let nullable = start.is_none()
        || matches!(length, Length::Null)
        || matches!(input.value, LiteralValue::Null {});
    let value = evaluate(name, &input.value, start, length, wide_start)?;
    let folded = !nullable || value.is_none();
    let result = SqlType {
        kind,
        nullable,
        origin: Origin::Absent {},
    };
    let ty = graph::insert_type(&mut program.table.type_table, result.clone());
    let root = if folded {
        graph::append_literal(program, ty, value.unwrap_or(LiteralValue::Null {}))
    } else {
        // SUBSTR can select the required input even when its length is NULL.
        // The projected type still has the CASE expression's nullability.
        let required = graph::insert_type(
            &mut program.table.type_table,
            SqlType {
                nullable: false,
                ..result
            },
        );
        let literal =
            graph::append_literal(program, required, value.expect("non-null CASE result"));
        graph::append_constant_call(
            program,
            OperatorObject::Builtin {
                registry: crate::frel::CALCITE.into(),
                registry_version: "1".into(),
                key: "SqlStdOperatorTable.CAST".into(),
            },
            vec![literal],
            ty,
            ObjectPosition::Absent {},
        )
    };
    let display = display(name, &cells);
    Ok(ConstantOperand {
        root,
        ty,
        folded,
        reduction_changed: true,
        display,
    })
}

fn evaluate(
    name: &str,
    input: &LiteralValue,
    start: Option<i64>,
    length: Length,
    wide_start: bool,
) -> Result<Option<LiteralValue>, Failure> {
    let slice = |size| match start {
        Some(start) => bounds(name, size, start, length, wide_start),
        None => Ok(None),
    };
    let length_error = || unsupported("negative SUBSTRING length requires a runtime call");
    Ok(match input {
        LiteralValue::Character { value } => slice(value.chars().count())?
            .map(|s| s.text(value).ok_or_else(length_error))
            .transpose()?
            .map(|value| LiteralValue::Character { value }),
        LiteralValue::Binary { value } => slice(value.len())?
            .map(|s| s.bytes(value).ok_or_else(length_error))
            .transpose()?
            .map(|value| LiteralValue::Binary { value }),
        LiteralValue::Null {} => None,
        _ => return Err(unsupported("expected a character or binary literal")),
    })
}

fn display(name: &str, cells: &[Cell]) -> SqlDisplay {
    let wrapped = name != "SUBSTRING" && cells[0].needs_non_bmp_wrapper();
    let render = |quoted| {
        let name = super::text_function::display_name(name, wrapped, quoted);
        let operands = cells
            .iter()
            .map(|c| c.text.render(quoted))
            .collect::<Vec<_>>()
            .join(", ");
        format!("{name}({operands})")
    };
    let mut display = SqlDisplay::atom(render(true));
    display.diagnostic = if name == "SUBSTR" && !wrapped {
        format!("({})", render(false))
    } else {
        render(false)
    };
    display
}

fn operands(args: &[&Expr]) -> Result<Vec<Cell>, Failure> {
    args.iter()
        .enumerate()
        .map(|(index, arg)| slice_operand(arg, index))
        .collect()
}

/// Calcite reduces integer casts and casts of bytes to unbounded VARBINARY
/// while building Rex. Keep the cast spelling in the validated SQL.
fn slice_operand(arg: &Expr, index: usize) -> Result<Cell, Failure> {
    let (expr, _) = super::without_parentheses(arg);
    let Expr::Cast {
        kind: kind @ (CastKind::Cast | CastKind::DoubleColon),
        expr: source,
        data_type,
        format: None,
    } = expr
    else {
        return Cell::parse(expr);
    };
    let cell = Cell::parse(source)?;
    if index != 0 && matches!(cell.value, LiteralValue::Integer { .. }) {
        return Cell::numeric_operand(expr);
    }
    if index == 0 && matches!(cell.value, LiteralValue::Binary { .. }) {
        let (target, spelling) = super::table::null_cast_type(data_type)?;
        if matches!(
            target,
            TypeKind::Binary {
                fixed: false,
                length: Precision::Unspecified
            }
        ) {
            return Ok(Cell {
                kind: target,
                value: cell.value,
                text: CellText::Cast {
                    operand: Box::new(cell.text),
                    target: spelling,
                    postfix: *kind == CastKind::DoubleColon,
                },
            });
        }
    }
    Cell::parse(expr)
}

fn index_value(cell: &Cell) -> Result<Option<i64>, Failure> {
    match (&cell.kind, &cell.value) {
        (TypeKind::Integer { signed: true, .. }, LiteralValue::Integer { value }) => value
            .parse()
            .map(Some)
            .map_err(|_| unsupported("slice index exceeds BIGINT")),
        (TypeKind::Integer { signed: true, .. } | TypeKind::Null {}, LiteralValue::Null {}) => {
            Ok(None)
        }
        _ => Err(unsupported("expected a signed integer slice index")),
    }
}

fn fold_fails_for_operands(name: &str, cells: &[Cell]) -> bool {
    let Some((input, indices)) = cells.split_first() else {
        return false;
    };
    // NON_BMP_LITERAL is a runtime call, so this slice never reaches the
    // constant executor and cannot prevent its siblings from folding.
    if input.needs_non_bmp_wrapper() {
        return false;
    }
    if name == "SUBSTR" {
        return match (indices, &input.value) {
            ([start, _], LiteralValue::Character { value }) => {
                substr::start_overflows(value.chars().count(), start)
            }
            ([start, _], LiteralValue::Binary { value }) => {
                substr::start_overflows(value.len(), start)
            }
            _ => false,
        };
    }
    if !has_overload(name, &input.kind, indices.iter().map(|i| &i.kind)) {
        return true;
    }
    match (name, indices) {
        ("SUBSTRING", [start, length]) => {
            !matches!(input.value, LiteralValue::Null {})
                && !matches!(start.value, LiteralValue::Null {})
                && index_value(length).is_ok_and(|value| value.is_some_and(|n| n < 0))
        }
        _ => false,
    }
}

/// Calcite has no LEFT/RIGHT overload for a Java long. With untyped NULL
/// input its generated call is also ambiguous for byte and short indices.
fn has_overload<'a>(
    name: &str,
    input: &TypeKind,
    mut indices: impl Iterator<Item = &'a TypeKind>,
) -> bool {
    indices.all(|kind| match kind {
        TypeKind::Integer {
            width: IntegerWidth::I8 | IntegerWidth::I16,
            ..
        } => !matches!(input, TypeKind::Null {}),
        TypeKind::Integer {
            width: IntegerWidth::I64,
            ..
        } => !matches!(name, "LEFT" | "RIGHT"),
        _ => true,
    })
}

/// Rex evaluates a batch of reducible projections together. One failed slice
/// leaves the other expressions in the same projection unreduced.
pub(super) fn fold_fails(expr: &Expr) -> bool {
    SliceSyntax::parse(expr).is_some_and(|syntax| {
        operands(&syntax.args).is_ok_and(|cells| fold_fails_for_operands(syntax.name, &cells))
    })
}

fn retained(
    program: &mut Program,
    name: &str,
    arguments: &[&Expr],
    cells: &[Cell],
    tokens: &DeclarationTokens<'_>,
    position: Coordinates,
) -> Result<ConstantOperand, Failure> {
    let function = StringSlice::named(name).ok_or_else(|| unsupported("unknown slice function"))?;
    let bound = cells
        .iter()
        .zip(arguments)
        .map(|(cell, arg)| cell.emit(program, tokens, arg))
        .collect::<Result<Vec<_>, _>>()?;
    let types = bound
        .iter()
        .map(|(_, ty)| &program.table.type_table.types[ty.0 as usize])
        .collect::<Vec<_>>();
    let result = function
        .result(&types)
        .ok_or_else(|| unsupported(format!("unsupported {name} signature")))?;
    let ty = graph::insert_type(&mut program.table.type_table, result);
    let root = graph::append_constant_call(
        program,
        OperatorObject::Builtin {
            registry: crate::frel::CALCITE.into(),
            registry_version: "1".into(),
            key: function.key().into(),
        },
        bound.into_iter().map(|(root, _)| root).collect(),
        ty,
        ObjectPosition::user(position),
    );
    let display = display(name, cells);
    Ok(ConstantOperand {
        root,
        ty,
        folded: false,
        reduction_changed: false,
        display,
    })
}

fn bounds(
    name: &str,
    size: usize,
    start: i64,
    length: Length,
    wide_start: bool,
) -> Result<Option<SliceBounds>, Failure> {
    let mut start = start;
    let mut length = length;
    match name {
        "LEFT" => return Ok(Some(SliceBounds::Left(i128::from(start)))),
        "RIGHT" => return Ok(Some(SliceBounds::Right(i128::from(start)))),
        "SUBSTRING" => {}
        "SUBSTR" => {
            // The BigQuery convertlet's three-argument CASE returns the input
            // when start + (length(input) + 1) is less than one, even for a NULL length.
            if start < 0 || !matches!(length, Length::Omitted) {
                let width = if wide_start {
                    IntegerWidth::I64
                } else {
                    IntegerWidth::I32
                };
                let adjusted = substr::adjusted_index(size, start, width).ok_or_else(|| {
                    unsupported("SUBSTR index arithmetic requires a runtime call")
                })?;
                if adjusted < 1 && !matches!(length, Length::Omitted) {
                    return Ok(Some(SliceBounds::Left(size as i128)));
                }
                if start < 0 {
                    start = adjusted;
                }
            }
            start = start.max(1);
            if let Length::Count(n) = length {
                length = Length::Count(n.max(0));
            }
        }
        _ => unreachable!("expected a slice function"),
    }
    let length = match length {
        Length::Omitted => None,
        Length::Null => return Ok(None),
        Length::Count(n) => Some(i128::from(n)),
    };
    Ok(Some(SliceBounds::Substring {
        start: i128::from(start),
        length,
    }))
}
