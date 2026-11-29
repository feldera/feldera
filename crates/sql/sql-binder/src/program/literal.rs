//! SQL literals shared by VALUES and constant SELECT projections.

pub(super) mod temporal;
mod utf16;
pub(super) use utf16::check_string_literals;

use super::{
    graph::{self, ProjectValue, TableOperand, insert_type},
    source::DeclarationTokens,
};
use crate::{Expr, Failure, Value, unsupported};
use feldera_sql_rel_model::{
    TypeId, TypeTable,
    expression_objects::ObjectPosition,
    expressions::ExprId,
    literals::{ExactDecimal, LiteralValue, scientific_notation},
    operators::{INTERNAL_REGISTRY, NON_BMP_LITERAL_KEY, OperatorObject},
    program::Program,
    source::Origin,
    types::{CharacterMetadata, FloatFlavor, IntegerWidth, Precision, SqlType, TypeKind},
};
use sqlparser_064::ast::{CastKind, UnaryOperator};
use std::borrow::Cow;

/// The Java parser wraps supplementary character literals before validation.
/// An enclosing call copied by that rewrite retains its unresolved SQL spelling.
pub(super) fn has_supplementary_string(expression: &impl sqlparser_064::ast::Visit) -> bool {
    use std::ops::ControlFlow;
    sqlparser_064::ast::visit_expressions(expression, |expr| {
        if let Expr::Value(literal) = expr
            && let Value::SingleQuotedString(text)
            | Value::UnicodeStringLiteral(text)
            | Value::EscapedStringLiteral(text) = &literal.value
            && text.chars().any(|c| c.len_utf16() == 2)
        {
            return ControlFlow::Break(());
        }
        ControlFlow::Continue(())
    })
    .is_break()
}

pub(super) enum CellText {
    Literal(String),
    FoldedCall(&'static str),
    NumericInterval(super::source::SqlDisplay),
    Cast {
        operand: Box<Self>,
        target: super::table::TypeSpelling,
        postfix: bool,
    },
}

impl CellText {
    pub(super) fn cast_null(target: super::table::TypeSpelling, postfix: bool) -> Self {
        Self::Cast {
            operand: Box::new(Self::Literal("NULL".into())),
            target,
            postfix,
        }
    }

    pub(super) fn render(&self, quoted: bool) -> Cow<'_, str> {
        match self {
            Self::Literal(text) => Cow::Borrowed(text),
            Self::FoldedCall(text) => Cow::Borrowed(text),
            Self::NumericInterval(text) => Cow::Borrowed(if quoted {
                &text.pretty
            } else {
                &text.diagnostic
            }),
            Self::Cast {
                operand,
                target,
                postfix,
            } => Cow::Owned(target.cast(&operand.render(quoted), quoted, *postfix)),
        }
    }
}

pub(super) fn is_null_literal(mut expr: &Expr) -> bool {
    while let Expr::Nested(inner) = expr {
        expr = inner;
    }
    matches!(expr, Expr::Value(literal) if literal.value == Value::Null)
}

pub(super) struct Cell {
    pub(super) value: LiteralValue,
    pub(super) kind: TypeKind,
    pub(super) text: CellText,
}

impl Cell {
    pub(super) fn signed_integer(&self, width: IntegerWidth) -> Option<LiteralValue> {
        let (LiteralValue::Character { value } | LiteralValue::Integer { value }) = &self.value
        else {
            return None;
        };
        let number = value.trim_matches(|c| c <= ' ').parse::<i64>().ok()?;
        width
            .contains_signed(number)
            .then(|| LiteralValue::Integer {
                value: number.to_string(),
            })
    }

    /// Calcite screens the alphabet before calling Java's decimal floating-point parser.
    pub(super) fn float_value(&self, flavor: FloatFlavor) -> Option<LiteralValue> {
        let text = match &self.value {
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
            LiteralValue::Integer { .. } | LiteralValue::Decimal { .. } => self.text.render(false),
            LiteralValue::Float64 { bits } => {
                return Some(match flavor {
                    FloatFlavor::Real => LiteralValue::Float32 {
                        bits: (f64::from_bits(*bits) as f32).to_bits(),
                    },
                    FloatFlavor::Double => LiteralValue::Float64 { bits: *bits },
                    _ => return None,
                });
            }
            _ => return None,
        };
        match flavor {
            FloatFlavor::Real => Some(LiteralValue::Float32 {
                bits: text.parse::<f32>().ok()?.to_bits(),
            }),
            FloatFlavor::Double => Some(LiteralValue::Float64 {
                bits: text.parse::<f64>().ok()?.to_bits(),
            }),
            _ => None,
        }
    }

    fn character(text: &str, prefix: &str, metadata: CharacterMetadata) -> Self {
        Self {
            value: LiteralValue::Character { value: text.into() },
            kind: TypeKind::Character {
                fixed: true,
                length: Precision::Specified(text.encode_utf16().count() as u32),
                metadata,
            },
            text: CellText::Literal(format!("{prefix}'{}'", text.replace('\'', "''"))),
        }
    }

    pub(super) fn as_nullable_integer(&self) -> Result<Option<i32>, Failure> {
        match (&self.kind, &self.value) {
            (
                TypeKind::Integer {
                    width: IntegerWidth::I32,
                    signed: true,
                },
                LiteralValue::Integer { value },
            ) => value
                .parse()
                .map(Some)
                .map_err(|_| unsupported("invalid INTEGER literal")),
            (
                TypeKind::Integer {
                    width: IntegerWidth::I32,
                    signed: true,
                }
                | TypeKind::Null {},
                LiteralValue::Null {},
            ) => Ok(None),
            _ => Err(unsupported("expected an INTEGER or NULL literal")),
        }
    }

    pub(super) fn needs_non_bmp_wrapper(&self) -> bool {
        self.value.contains_supplementary_character()
    }

    pub(super) fn sql_type(&self) -> SqlType {
        SqlType {
            nullable: matches!(self.value, LiteralValue::Null {}),
            kind: self.kind.clone(),
            origin: Origin::Absent {},
        }
    }

    pub(super) fn into_projection(
        self,
        types: &mut TypeTable,
        tokens: &DeclarationTokens<'_>,
        expression: &Expr,
    ) -> Result<(ProjectValue, String, String), Failure> {
        let source = self.sql_type();
        let wrapped = self.value.non_bmp_result_type(&source);
        let ty = insert_type(types, source);
        let mut value = match self.value {
            LiteralValue::Integer { value } => ProjectValue::Integer {
                ty,
                value: value
                    .parse()
                    .map_err(|_| unsupported("integer projection exceeds BIGINT"))?,
            },
            LiteralValue::Null {} => ProjectValue::Null(ty),
            value => ProjectValue::Literal { ty, value },
        };
        if let Some(result) = wrapped {
            value = ProjectValue::Call {
                registry: INTERNAL_REGISTRY,
                key: NON_BMP_LITERAL_KEY,
                arguments: vec![TableOperand::Computed(Box::new(value))],
                ty: insert_type(types, result),
                position: ObjectPosition::Present {
                    position: tokens.literal_position(expression)?,
                    internal: None,
                },
            };
        }
        Ok((
            value,
            self.text.render(true).into_owned(),
            self.text.render(false).into_owned(),
        ))
    }

    pub(super) fn emit(
        &self,
        program: &mut Program,
        tokens: &DeclarationTokens<'_>,
        expr: &Expr,
    ) -> Result<(ExprId, TypeId), Failure> {
        let source = self.sql_type();
        let wrapped = self.value.non_bmp_result_type(&source);
        let ty = graph::insert_type(&mut program.table.type_table, source);
        let literal = graph::append_literal(program, ty, self.value.clone());
        if let Some(result) = wrapped {
            let result = graph::insert_type(&mut program.table.type_table, result);
            Ok((
                graph::append_constant_call(
                    program,
                    OperatorObject::non_bmp_literal(),
                    vec![literal],
                    result,
                    ObjectPosition::Present {
                        position: tokens.literal_position(expr)?,
                        internal: None,
                    },
                ),
                result,
            ))
        } else {
            Ok((literal, ty))
        }
    }

    pub(super) fn number(text: &str, negative: bool) -> Result<Self, Failure> {
        if text.contains(['e', 'E']) {
            let sql = scientific_notation(text)
                .ok_or_else(|| unsupported("invalid approximate numeric literal"))?;
            let value: f64 = text
                .parse()
                .map_err(|_| unsupported("invalid DOUBLE literal"))?;
            if !value.is_finite() || negative && value == 0.0 {
                return Err(unsupported(
                    "approximate literal requires a runtime expression",
                ));
            }
            let (value, sql) = if negative {
                (-value, format!("-{sql}"))
            } else {
                (value, sql)
            };
            return Ok(Self {
                value: LiteralValue::Float64 {
                    bits: value.to_bits(),
                },
                kind: TypeKind::Float {
                    flavor: FloatFlavor::Double,
                },
                text: CellText::Literal(sql),
            });
        }
        let (whole, fraction) = text.split_once('.').unwrap_or((text, ""));
        if whole.is_empty() && fraction.is_empty()
            || !whole
                .bytes()
                .chain(fraction.bytes())
                .all(|b| b.is_ascii_digit())
        {
            return Err(unsupported("expected an exact numeric VALUES literal"));
        }
        let sign = if negative { "-" } else { "" };
        if fraction.is_empty()
            && let Ok(n) = format!("{sign}{whole}").parse::<i64>()
        {
            let width = if i32::try_from(n).is_ok() {
                IntegerWidth::I32
            } else {
                IntegerWidth::I64
            };
            let sql = n.to_string();
            return Ok(Self {
                value: LiteralValue::Integer { value: sql.clone() },
                kind: TypeKind::Integer {
                    width,
                    signed: true,
                },
                text: CellText::Literal(sql),
            });
        }

        // Calcite counts the digits in the token, including leading zeros.
        // The coefficient itself has no leading zeros or negative zero.
        let precision = whole.len() + fraction.len();
        if precision > 38 {
            return Err(unsupported("exact numeric literal exceeds 38 digits"));
        }
        let scale = fraction.len() as u32;
        let coefficient = format!("{sign}{whole}{fraction}")
            .parse::<i128>()
            .map_err(|_| unsupported("invalid decimal coefficient"))?;
        let decimal = ExactDecimal {
            coefficient: coefficient.to_string(),
            scale: scale as i32,
        };
        let (sql, _) = decimal.sql_and_digest().expect("checked SQL decimal");
        Ok(Self {
            value: LiteralValue::Decimal { value: decimal },
            kind: TypeKind::Decimal {
                precision: precision as u32,
                scale,
                explicit_scale: true,
            },
            text: CellText::Literal(sql),
        })
    }

    /// RexBuilder can change the width of an integer literal without running the
    /// constant executor. Keep the inner CAST in the validated SQL spelling.
    pub(super) fn with_integer_width_cast(expr: &Expr) -> Result<Self, Failure> {
        let (inner, _) = super::without_parentheses(expr);
        if let Expr::Cast { expr: arg, .. } = inner
            && Self::parse(arg).is_ok_and(|cell| matches!(cell.value, LiteralValue::Integer { .. }))
        {
            return Self::numeric_operand(inner);
        }
        Self::parse(expr)
    }

    /// Fold an integer or character literal explicitly cast to a signed integer.
    /// Keep the cast in the validated SQL text even when its Rex value is a literal.
    pub(super) fn numeric_operand(expr: &Expr) -> Result<Self, Failure> {
        let Expr::Cast {
            kind: kind @ (CastKind::Cast | CastKind::DoubleColon),
            expr: inner,
            data_type,
            format: None,
        } = expr
        else {
            return Self::parse(expr);
        };
        if is_null_literal(inner) {
            return Self::parse(expr);
        }
        let cell = Self::parse(inner)?;
        let (target, spelling) = super::table::null_cast_type(data_type)?;
        let TypeKind::Integer {
            width,
            signed: true,
        } = target
        else {
            return Err(unsupported("expected a signed integer literal cast"));
        };
        let text = match &cell.value {
            LiteralValue::Integer { value } => value.as_str(),
            LiteralValue::Character { value } => value.trim_matches(' '),
            _ => return Err(unsupported("expected integer or character cast operand")),
        };
        let number = text
            .parse::<i64>()
            .ok()
            .filter(|&n| width.contains_signed(n))
            .ok_or_else(|| unsupported("integer cast requires runtime evaluation"))?;
        Ok(Self {
            kind: target,
            value: LiteralValue::Integer {
                value: number.to_string(),
            },
            text: CellText::Cast {
                operand: Box::new(cell.text),
                target: spelling,
                postfix: *kind == CastKind::DoubleColon,
            },
        })
    }

    pub(super) fn parse_projection(
        program: &mut Program,
        tokens: &DeclarationTokens<'_>,
        expr: &Expr,
    ) -> Result<Self, Failure> {
        let (expr, _) = super::without_parentheses(expr);
        if let Expr::Cast { expr: operand, .. } = expr {
            return Self::parse_null_cast(expr, |data_type| {
                super::table::located_null_cast_type(program, data_type, || {
                    tokens.cast_type_position(operand)
                })
            });
        }
        Self::parse(expr)
    }

    fn parse_null_cast(
        cast: &Expr,
        resolve: impl FnOnce(
            &crate::DataType,
        ) -> Result<(TypeKind, super::table::TypeSpelling), Failure>,
    ) -> Result<Self, Failure> {
        let Expr::Cast {
            kind: syntax @ (CastKind::Cast | CastKind::DoubleColon),
            expr,
            data_type,
            format: None,
        } = cast
        else {
            return Err(unsupported("expected a literal VALUES element"));
        };
        if !is_null_literal(expr) {
            return Err(unsupported("expected a literal VALUES element"));
        }
        let (kind, ty) = resolve(data_type)?;
        Ok(Self {
            kind,
            value: LiteralValue::Null {},
            text: CellText::cast_null(ty, *syntax == CastKind::DoubleColon),
        })
    }

    /// The TYPEOF convertlet resolves its untyped NULL operand during SQL conversion.
    pub(super) fn typeof_null(args: &[&Expr]) -> Option<Self> {
        let [arg] = args else { return None };
        is_null_literal(arg).then(|| Self {
            value: LiteralValue::Character {
                value: "NULL".into(),
            },
            kind: SqlType::varchar(false).kind,
            text: CellText::FoldedCall("TYPEOF(NULL)"),
        })
    }

    pub(super) fn parse(expr: &Expr) -> Result<Self, Failure> {
        match expr {
            Expr::Nested(expr) => Self::parse(expr),
            Expr::Function(function) => {
                let (name, args) = crate::scalar_args(function)?;
                if name.eq_ignore_ascii_case("TYPEOF")
                    && let Some(value) = Self::typeof_null(&args)
                {
                    return Ok(value);
                }
                Err(unsupported("expected a literal VALUES element"))
            }
            Expr::Cast { .. } => Self::parse_null_cast(expr, super::table::null_cast_type),
            Expr::Identifier(ident)
                if ident.quote_style.is_none() && ident.value.eq_ignore_ascii_case("UNKNOWN") =>
            {
                Ok(Self {
                    kind: TypeKind::Boolean {},
                    value: LiteralValue::Null {},
                    text: CellText::Literal("UNKNOWN".into()),
                })
            }
            Expr::TypedString(typed)
                if typed.data_type
                    == crate::DataType::Decimal(sqlparser_064::ast::ExactNumberInfo::None) =>
            {
                let Value::SingleQuotedString(text) = &typed.value.value else {
                    return Err(unsupported("expected a quoted DECIMAL"));
                };
                Self::quoted_decimal(text)
                    .ok_or_else(|| unsupported("DECIMAL literal exceeds the supported precision"))
            }
            Expr::TypedString(typed) => {
                let Value::SingleQuotedString(text) = &typed.value.value else {
                    return Err(unsupported("expected a quoted typed literal"));
                };
                if typed.data_type == crate::DataType::Uuid {
                    let bytes = feldera_sql_rel_model::literals::uuid_from_text(text)
                        .ok_or_else(|| unsupported("invalid UUID literal"))?;
                    return Ok(Self {
                        value: LiteralValue::Uuid { bytes },
                        kind: TypeKind::Uuid {},
                        text: CellText::Literal(format!("UUID '{text}'")),
                    });
                }
                temporal::parse(&typed.data_type, text)
                    .ok_or_else(|| unsupported("unsupported typed literal"))
            }
            Expr::UnaryOp {
                op: op @ (UnaryOperator::Plus | UnaryOperator::Minus),
                expr,
            } => {
                if let Expr::Value(lit) = super::without_parentheses(expr).0
                    && let Value::Number(digits, false) = &lit.value
                {
                    return Self::number(digits, *op == UnaryOperator::Minus);
                }
                Err(unsupported("expected a signed numeric literal in VALUES"))
            }
            Expr::Value(lit) => {
                let (value, kind, sql) = match &lit.value {
                    Value::Number(digits, false) => return Self::number(digits, false),
                    Value::Null => (LiteralValue::Null {}, TypeKind::Null {}, "NULL".into()),
                    Value::Unknown => (
                        LiteralValue::Null {},
                        TypeKind::Boolean {},
                        "UNKNOWN".into(),
                    ),
                    Value::Boolean(v) => (
                        LiteralValue::Boolean { value: *v },
                        TypeKind::Boolean {},
                        if *v { "TRUE" } else { "FALSE" }.into(),
                    ),
                    Value::SingleQuotedString(text) => {
                        return Ok(Self::character(text, "", CharacterMetadata::implicit()));
                    }
                    Value::EscapedStringLiteral(text) | Value::UnicodeStringLiteral(text) => {
                        return Ok(Self::character(
                            text,
                            "_UTF16",
                            CharacterMetadata::utf16_literal(),
                        ));
                    }
                    Value::HexStringLiteral(text)
                        if text.len().is_multiple_of(2)
                            && text.bytes().all(|c| c.is_ascii_hexdigit()) =>
                    {
                        let bytes = (0..text.len())
                            .step_by(2)
                            .map(|i| {
                                u8::from_str_radix(&text[i..i + 2], 16).expect("checked hex digits")
                            })
                            .collect::<Vec<_>>();
                        (
                            LiteralValue::Binary { value: bytes },
                            TypeKind::Binary {
                                fixed: true,
                                length: Precision::Specified((text.len() / 2) as u32),
                            },
                            format!("X'{}'", text.to_ascii_uppercase()),
                        )
                    }
                    _ => return Err(unsupported("unsupported SQL literal")),
                };
                Ok(Self {
                    value,
                    kind,
                    text: CellText::Literal(sql),
                })
            }
            _ => Err(unsupported("expected a literal VALUES element")),
        }
    }

    /// Calcite parses a typed DECIMAL string as BigDecimal before deriving
    /// its SQL type from the plain spelling. Leading zeros in SQL tokens
    /// contribute to precision, while leading zeros in this string do not.
    fn quoted_decimal(text: &str) -> Option<Self> {
        let sql = feldera_sql_parser::plain_decimal(text)?;
        Self::number(sql.trim_start_matches('-'), sql.starts_with('-')).ok()
    }
}
