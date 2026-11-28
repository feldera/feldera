//! Bind the character overloads of SPLIT. Calcite represents a reduced array
//! as an ARRAY constructor and retains the call when the result has no elements.
use super::{
    ConstantOperand, graph,
    graph::{ProjectInput, ProjectValue, TableOperand},
    literal::Cell,
    source::{DeclarationTokens, SqlDisplay},
    string_cast::literal_operand,
};
use crate::{Expr, Failure, unsupported};
use feldera_fold_probe::{SemanticsProfile, split_string};
use feldera_sql_rel_model::{
    TypeId, TypeTable,
    expression_objects::ObjectPosition,
    literals::LiteralValue,
    operators::OperatorObject,
    program::Program,
    relation_metadata::Coordinates,
    source::Origin,
    types::{Cardinality, CharacterMetadata, Precision, SqlType, TypeKind},
};

fn text(cell: &Cell) -> Result<Option<&str>, Failure> {
    match (&cell.kind, &cell.value) {
        (TypeKind::Character { .. }, LiteralValue::Character { value }) => Ok(Some(value)),
        (TypeKind::Character { .. } | TypeKind::Null {}, LiteralValue::Null {}) => Ok(None),
        _ => Err(unsupported("expected a character argument to SPLIT")),
    }
}

pub(super) fn bind(
    program: &mut Program,
    args: &[&Expr],
    tokens: &DeclarationTokens<'_>,
    position: Coordinates,
    fold: bool,
) -> Result<ConstantOperand, Failure> {
    let (input, delimiter) = match args {
        [input] => (literal_operand(input, tokens)?, None),
        [input, delimiter] => (
            literal_operand(input, tokens)?,
            Some(literal_operand(delimiter, tokens)?),
        ),
        _ => return Err(unsupported("SPLIT expects one or two arguments")),
    };
    let cells = || std::iter::once(&input).chain(&delimiter);
    let wrapped = cells().any(Cell::needs_non_bmp_wrapper);
    let render = |quoted| {
        let name = match (wrapped, quoted) {
            (true, true) => "`split`",
            (true, false) => "split",
            _ => "SPLIT",
        };
        let args = cells()
            .map(|cell| cell.text.render(quoted))
            .collect::<Vec<_>>();
        format!("{name}({})", args.join(", "))
    };
    let mut display = SqlDisplay::atom(render(true));
    display.diagnostic = render(false);
    let operands = text(&input)?.zip(match &delimiter {
        Some(cell) => text(cell)?,
        None => Some(","),
    });
    let (element, ty) = result_type(&mut program.table.type_table, operands.is_none());
    if fold && !wrapped {
        let Some((input, delimiter)) = operands else {
            return Ok(ConstantOperand {
                root: graph::append_literal(program, ty, LiteralValue::Null {}),
                ty,
                display,
                folded: true,
                reduction_changed: true,
            });
        };
        let parts = split_string(input, delimiter, SemanticsProfile::LegacyJanino)
            .map_err(|_| unsupported("SPLIT result exceeds the folding budget"))?;
        if !parts.is_empty() {
            let args = parts
                .into_iter()
                .map(|part| {
                    graph::append_literal(
                        program,
                        element,
                        LiteralValue::Character {
                            value: part.to_owned(),
                        },
                    )
                })
                .collect();
            let root = graph::append_constant_call(
                program,
                OperatorObject::array_constructor(),
                args,
                ty,
                ObjectPosition::Absent {},
            );
            return Ok(ConstantOperand {
                root,
                ty,
                display,
                folded: false,
                reduction_changed: true,
            });
        }
    }
    if !fold && operands.is_none() {
        return Err(unsupported("unreduced SPLIT with nullable arguments"));
    }
    let args = cells()
        .zip(args)
        .map(|(cell, expr)| cell.emit(program, tokens, expr).map(|(root, _)| root))
        .collect::<Result<_, _>>()?;
    let root = graph::append_constant_call(
        program,
        OperatorObject::split(),
        args,
        ty,
        ObjectPosition::user(position),
    );
    Ok(ConstantOperand {
        root,
        ty,
        display,
        folded: false,
        reduction_changed: false,
    })
}

/// SPLIT on character input always produces unbounded, non-null VARCHAR elements.
fn result_type(types: &mut TypeTable, nullable: bool) -> (TypeId, TypeId) {
    let element = graph::insert_type(
        types,
        SqlType {
            nullable: false,
            origin: Origin::Absent {},
            kind: TypeKind::Character {
                fixed: false,
                length: Precision::Unspecified,
                metadata: CharacterMetadata::implicit(),
            },
        },
    );
    let ty = graph::insert_type(
        types,
        SqlType {
            nullable,
            origin: Origin::Absent {},
            kind: TypeKind::Array {
                element,
                cardinality: Cardinality::Unbounded,
            },
        },
    );
    (element, ty)
}

pub(super) fn column_call(
    types: &mut TypeTable,
    args: &[&Expr],
    column: impl Fn(&Expr) -> Result<ProjectInput, Failure>,
    render: impl Fn(ProjectInput) -> (String, String),
    tokens: &DeclarationTokens,
    position: Coordinates,
) -> Result<(ProjectValue, String, String), Failure> {
    if !(1..=2).contains(&args.len()) {
        return Err(unsupported("SPLIT expects one or two arguments"));
    }
    let mut arguments = Vec::with_capacity(args.len());
    let mut pretty = Vec::new();
    let mut diagnostic = Vec::new();
    let mut nullable = false;
    let mut has_column = false;
    for &arg in args {
        let (arg, _) = super::without_parentheses(arg);
        let (value, sql, diagnostic_sql) = match arg {
            Expr::Identifier(_) | Expr::CompoundIdentifier(_) => {
                let input = column(arg)?;
                let ty = &types.types[input.ty.0 as usize];
                if !matches!(ty.kind, TypeKind::Character { .. }) {
                    return Err(unsupported("SPLIT requires a character column"));
                }
                has_column = true;
                nullable |= ty.nullable;
                let (sql, diagnostic) = render(input);
                (TableOperand::Column(input), sql, diagnostic)
            }
            expr => {
                let cell = literal_operand(expr, tokens)?;
                let is_null = text(&cell)?.is_none();
                if cell.needs_non_bmp_wrapper() {
                    return Err(unsupported(
                        "SPLIT column argument requires a Unicode wrapper",
                    ));
                }
                nullable |= is_null;
                let ty = graph::insert_type(
                    types,
                    SqlType {
                        kind: cell.kind,
                        nullable: is_null,
                        origin: Origin::Absent {},
                    },
                );
                let value = TableOperand::Computed(Box::new(ProjectValue::Literal {
                    ty,
                    value: cell.value,
                }));
                (
                    value,
                    cell.text.render(true).into_owned(),
                    cell.text.render(false).into_owned(),
                )
            }
        };
        arguments.push(value);
        pretty.push(sql);
        diagnostic.push(diagnostic_sql);
    }
    if !has_column {
        return Err(unsupported(
            "SPLIT over a table with constant arguments requires reduction",
        ));
    }
    let (_, ty) = result_type(types, nullable);
    Ok((
        ProjectValue::Call {
            registry: crate::frel::CALCITE,
            key: feldera_sql_rel_model::operators::SPLIT_KEY,
            arguments,
            ty,
            position: ObjectPosition::user(position),
        },
        format!("SPLIT({})", pretty.join(", ")),
        format!("SPLIT({})", diagnostic.join(", ")),
    ))
}
