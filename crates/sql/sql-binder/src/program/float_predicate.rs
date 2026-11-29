//! Calcite folds predicates on exact numeric constants and retains calls on approximate values.
use super::{
    ConstantOperand, graph,
    literal::{Cell, CellText},
    source::{DeclarationTokens, SqlDisplay},
    table::{TypeSpelling, null_cast_type},
    without_parentheses,
};
use crate::{
    Expr, Failure,
    frel::{CALCITE, arithmetic_key},
    unsupported,
};
use feldera_sql_rel_model::{
    expression_objects::{ObjectKind, ObjectPosition},
    literals::LiteralValue,
    operators::{FloatPredicate, OperatorObject},
    program::Program,
    relation_metadata::Coordinates,
    types::{FloatFlavor, SqlType, TypeKind},
};

use sqlparser_064::ast::{CastKind, Spanned, UnaryOperator};

struct FloatCast<'a> {
    source: &'a Expr,
    literal: Cell,
    flavor: FloatFlavor,
    spelling: TypeSpelling,
    postfix: bool,
    enclosing: usize,
}

impl<'a> FloatCast<'a> {
    fn parse(expr: &'a Expr) -> Option<Self> {
        let (expr, enclosing) = without_parentheses(expr);
        let Expr::Cast {
            kind: kind @ (CastKind::Cast | CastKind::DoubleColon),
            expr: source,
            data_type,
            format: None,
        } = expr
        else {
            return None;
        };
        let (
            TypeKind::Float {
                flavor: flavor @ (FloatFlavor::Real | FloatFlavor::Double),
            },
            spelling,
        ) = null_cast_type(data_type).ok()?
        else {
            return None;
        };
        let literal = Cell::parse(source).ok()?;
        Some(Self {
            source,
            literal,
            flavor,
            spelling,
            postfix: *kind == CastKind::DoubleColon,
            enclosing,
        })
    }

    /// Calcite screens the alphabet before calling Java's decimal floating-point parser.
    fn value(&self) -> Option<LiteralValue> {
        let text = match &self.literal.value {
            LiteralValue::Null {} => return Some(LiteralValue::Null {}),
            LiteralValue::Character { value } => {
                let value = value.trim_matches(|c| c <= ' ');
                if !matches!(value, "NaN" | "Infinity" | "+Infinity" | "-Infinity")
                    && !value.bytes().all(|b| {
                        b.is_ascii_digit() || matches!(b, b'+' | b'-' | b'.' | b'e' | b'E')
                    })
                {
                    return None;
                }
                std::borrow::Cow::Borrowed(value)
            }
            LiteralValue::Integer { .. } | LiteralValue::Decimal { .. } => {
                self.literal.text.render(false)
            }
            LiteralValue::Float64 { bits } => {
                return Some(match self.flavor {
                    FloatFlavor::Real => LiteralValue::Float32 {
                        bits: (f64::from_bits(*bits) as f32).to_bits(),
                    },
                    FloatFlavor::Double => LiteralValue::Float64 { bits: *bits },
                    _ => return None,
                });
            }
            _ => return None,
        };
        match self.flavor {
            FloatFlavor::Real => Some(LiteralValue::Float32 {
                bits: text.parse::<f32>().ok()?.to_bits(),
            }),
            FloatFlavor::Double => Some(LiteralValue::Float64 {
                bits: text.parse::<f64>().ok()?.to_bits(),
            }),
            _ => None,
        }
    }

    fn bind(
        self,
        program: &mut Program,
        tokens: &DeclarationTokens<'_>,
        fold: bool,
    ) -> Result<ConstantOperand, Failure> {
        let nullable = matches!(self.literal.value, LiteralValue::Null {});
        let ty = graph::insert_type(
            &mut program.table.type_table,
            SqlType {
                kind: TypeKind::Float {
                    flavor: self.flavor,
                },
                nullable,
                origin: feldera_sql_rel_model::source::Origin::Absent {},
            },
        );
        let value = self.value();
        if value.is_none() && !matches!(self.literal.value, LiteralValue::Character { .. }) {
            return Err(unsupported("unsupported literal cast to REAL or DOUBLE"));
        }
        let reduced = (fold || nullable) && value.is_some();
        let root = match value.filter(|_| reduced) {
            Some(value) => graph::append_literal(program, ty, value),
            None => {
                let position = if self.postfix {
                    tokens.postfix_cast_position(self.source, self.enclosing)?
                } else {
                    tokens.cast_position(self.source.span(), self.enclosing)?
                };
                let arg = self.literal.emit(program, tokens, self.source)?.0;
                graph::append_constant_call(
                    program,
                    builtin("SqlStdOperatorTable.CAST"),
                    vec![arg],
                    ty,
                    ObjectPosition::user(position),
                )
            }
        };
        let display = SqlDisplay::literal(&CellText::Cast {
            operand: Box::new(self.literal.text),
            target: self.spelling,
            postfix: self.postfix,
        });
        Ok(ConstantOperand {
            root,
            ty,
            display,
            folded: reduced,
            reduction_changed: reduced && !nullable,
        })
    }
}

/// A failed string conversion leaves all reducible expressions in the SELECT batch unchanged.
pub(super) fn fold_fails(expr: &Expr) -> bool {
    let Expr::Function(function) = without_parentheses(expr).0 else {
        return false;
    };
    let Ok((name, args)) = crate::scalar_args(function) else {
        return false;
    };
    let [arg] = args.as_slice() else { return false };
    FloatPredicate::named(&name.to_ascii_uppercase()).is_some()
        && FloatCast::parse(arg).is_some_and(|cast| {
            matches!(cast.literal.value, LiteralValue::Character { .. }) && cast.value().is_none()
        })
}

pub(super) fn argument(
    program: &mut Program,
    tokens: &DeclarationTokens<'_>,
    expr: &Expr,
    function: sqlparser_064::tokenizer::Span,
    fold: bool,
) -> Result<Option<ConstantOperand>, Failure> {
    if let Some(cast) = FloatCast::parse(expr) {
        return cast.bind(program, tokens, fold).map(Some);
    }
    if let Expr::UnaryOp {
        op: UnaryOperator::Minus,
        expr: child,
    } = without_parentheses(expr).0
        && let Some(cast) = FloatCast::parse(child)
    {
        let value = cast.bind(program, tokens, fold)?;
        let position = tokens.first_argument_position(function)?;
        return Ok(Some(negate(program, value, position)));
    }
    arithmetic(program, tokens, expr)
}

fn negate(
    program: &mut Program,
    mut value: ConstantOperand,
    position: Coordinates,
) -> ConstantOperand {
    value.root = graph::append_constant_call(
        program,
        builtin("SqlStdOperatorTable.UNARY_MINUS"),
        vec![value.root],
        value.ty,
        ObjectPosition::user(position),
    );
    value.display.pretty = format!("- {}", value.display.pretty);
    value.display.diagnostic = format!("(- {})", value.display.diagnostic);
    value.folded = false;
    value
}

fn builtin(key: &str) -> OperatorObject {
    OperatorObject::Builtin {
        registry: CALCITE.into(),
        registry_version: "1".into(),
        key: key.into(),
    }
}

/// An explicit minus on approximate zero survives as a separate Rex call.
fn numeric_literal(expr: &Expr) -> Option<(Cell, bool)> {
    if let Ok(cell) = Cell::parse(expr) {
        return Some((cell, false));
    }
    let Expr::UnaryOp {
        op: UnaryOperator::Minus,
        expr: inner,
    } = without_parentheses(expr).0
    else {
        return None;
    };
    let zero = Cell::parse(inner).ok()?;
    matches!(zero.value, LiteralValue::Float64 { bits: 0 }).then_some((zero, true))
}

/// Approximate literal arithmetic remains a Rex call, including division by zero.
fn arithmetic(
    program: &mut Program,
    tokens: &DeclarationTokens<'_>,
    expr: &Expr,
) -> Result<Option<ConstantOperand>, Failure> {
    let (expr, enclosing) = without_parentheses(expr);
    let Expr::BinaryOp { left, op, right } = expr else {
        return Ok(None);
    };
    let Some(lhs) = numeric_literal(left) else {
        return Ok(None);
    };
    let Some(rhs) = numeric_literal(right) else {
        return Ok(None);
    };
    if !matches!(lhs.0.kind, TypeKind::Float { .. }) || lhs.0.kind != rhs.0.kind {
        return Ok(None);
    }
    let key = arithmetic_key(&op.to_string(), false)?;
    let mut emit = |(cell, negative_zero): (Cell, bool), expr: &Expr| -> Result<_, Failure> {
        let (root, ty) = cell.emit(program, tokens, expr)?;
        let display = SqlDisplay::literal(&cell.text);
        let mut value = ConstantOperand {
            root,
            ty,
            display,
            folded: true,
            reduction_changed: false,
        };
        if negative_zero {
            let position = tokens.coordinates(tokens.literal_span(expr)?)?;
            value = negate(program, value, position);
        }
        Ok(value)
    };
    let lhs = emit(lhs, left)?;
    let rhs = emit(rhs, right)?;
    let ty = lhs.ty;
    let root = graph::append_constant_call(
        program,
        builtin(key),
        vec![lhs.root, rhs.root],
        ty,
        ObjectPosition::user(tokens.infix_literal_position(left, right, enclosing)?),
    );
    let display = SqlDisplay::binary(lhs.display, op, rhs.display)?;
    Ok(Some(ConstantOperand {
        root,
        ty,
        display,
        folded: false,
        reduction_changed: false,
    }))
}

pub(super) fn bind(
    program: &mut Program,
    predicate: FloatPredicate,
    input: ConstantOperand,
    position: Coordinates,
    fold: bool,
) -> Result<ConstantOperand, Failure> {
    let types = &mut program.table.type_table;
    let source = &types.types[input.ty.0 as usize];
    let result = FloatPredicate::result(source)
        .ok_or_else(|| unsupported("expected a numeric floating-point predicate operand"))?;
    let approximate = matches!(source.kind, TypeKind::Float { .. });
    let ty = graph::insert_type(types, result);
    let name = predicate.name();
    let mut display = SqlDisplay::atom(format!("{name}({})", input.display.pretty));
    display.diagnostic = format!("{name}({})", input.display.diagnostic);
    let argument = &mut program.expressions.expressions[input.root.0 as usize];
    if fold
        && !approximate
        && let ObjectKind::Literal { literal } = &mut argument.kind
    {
        // Constant binding allocates a fresh operand. Reuse it so the graph
        // has no unreachable numeric literal after reducing the predicate.
        argument.ty = ty;
        literal.ty = ty;
        literal.value = if matches!(literal.value, LiteralValue::Null {}) {
            LiteralValue::Null {}
        } else {
            LiteralValue::Boolean { value: false }
        };
        return Ok(ConstantOperand {
            root: input.root,
            ty,
            display,
            folded: true,
            reduction_changed: true,
        });
    }
    let root = graph::append_constant_call(
        program,
        builtin(predicate.key()),
        vec![input.root],
        ty,
        ObjectPosition::user(position),
    );
    Ok(ConstantOperand {
        root,
        ty,
        display,
        folded: false,
        reduction_changed: input.reduction_changed,
    })
}
