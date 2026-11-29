//! Constant character and byte functions in the Calcite reduction profile.

use super::{ConstantOperand, graph, literal::Cell, source::SqlDisplay};
use crate::{Expr, Failure, unsupported};
use feldera_fold_probe::{hex_bytes, initcap_ascii, md5_hex};
use feldera_sql_rel_model::{
    literals::LiteralValue,
    program::Program,
    source::Origin,
    types::{CharacterMetadata, IntegerWidth, Precision, SqlType, TypeKind},
};

/// The SQL-to-rel conversion resolves TYPEOF(NULL) before optimizer rules run.
pub(super) fn type_of_null(program: &mut Program) -> ConstantOperand {
    let ty = graph::insert_type(
        &mut program.table.type_table,
        SqlType {
            kind: TypeKind::Character {
                fixed: false,
                length: Precision::Unspecified,
                metadata: CharacterMetadata::implicit(),
            },
            nullable: false,
            origin: Origin::Absent {},
        },
    );
    ConstantOperand {
        root: graph::append_literal(
            program,
            ty,
            LiteralValue::Character {
                value: "NULL".into(),
            },
        ),
        ty,
        folded: true,
        reduction_changed: false,
        display: SqlDisplay::atom("TYPEOF(NULL)".into()),
    }
}

#[derive(Clone, Copy)]
pub(super) enum Function {
    Length,
    Octets,
    Ascii,
    Reverse,
    Md5,
    Upper,
    Lower,
    InitCap,
}

impl Function {
    pub(super) fn named(name: &str) -> Option<Self> {
        Some(match name {
            "CHARACTER_LENGTH" | "CHAR_LENGTH" | "LEN" | "LENGTH" => Self::Length,
            "OCTET_LENGTH" => Self::Octets,
            "ASCII" => Self::Ascii,
            "REVERSE" => Self::Reverse,
            "MD5" => Self::Md5,
            "UPPER" => Self::Upper,
            "LOWER" => Self::Lower,
            "INITCAP" => Self::InitCap,
            _ => return None,
        })
    }

    pub(super) fn bind(
        self,
        program: &mut Program,
        name: &str,
        arguments: &[&Expr],
        fold: bool,
    ) -> Result<ConstantOperand, Failure> {
        let &[argument] = arguments else {
            return Err(unsupported(format!("{name} expects one argument")));
        };
        let cell = Cell::parse(argument)?;
        if !fold || cell.needs_non_bmp_wrapper() {
            return Err(unsupported(format!("{name} requires runtime evaluation")));
        }
        if !matches!(
            cell.kind,
            TypeKind::Character { .. } | TypeKind::Binary { .. } | TypeKind::Null {}
        ) {
            return Err(unsupported(format!("{name} operand requires coercion")));
        }
        let to_text = matches!(cell.kind, TypeKind::Binary { .. })
            && !matches!(self, Self::Md5 | Self::Octets);
        let to_bytes =
            matches!(cell.kind, TypeKind::Character { .. }) && matches!(self, Self::Octets);
        let varchar = || TypeKind::Character {
            fixed: false,
            length: Precision::Unspecified,
            metadata: CharacterMetadata::implicit(),
        };
        let mut kind = if to_text {
            varchar()
        } else {
            cell.kind.clone()
        };
        match self {
            Self::Length | Self::Octets | Self::Ascii => {
                kind = TypeKind::Integer {
                    width: IntegerWidth::I32,
                    signed: true,
                }
            }
            Self::Md5 => kind = varchar(),
            Self::Reverse => {
                if let TypeKind::Character { fixed, .. } = &mut kind {
                    *fixed = false;
                }
            }
            _ => {}
        }
        let value = match &cell.value {
            LiteralValue::Character { value }
                if matches!(self, Self::Octets) && cell.kind.charset() == Some("UTF-16LE") =>
            {
                integer(value.encode_utf16().count() * 2)
            }
            LiteralValue::Character { value } => self.fold_text(value)?,
            LiteralValue::Binary { value } => match self {
                Self::Md5 => LiteralValue::Character {
                    value: md5_hex(value),
                },
                Self::Octets => integer(value.len()),
                _ => {
                    // Calcite's implicit binary-to-VARCHAR cast spells each byte in lowercase hex.
                    self.fold_text(&hex_bytes(value))?
                }
            },
            LiteralValue::Null {} => LiteralValue::Null {},
            _ => return Err(unsupported(format!("expected a string literal in {name}"))),
        };
        let render = |quoted| {
            let text = cell.text.render(quoted);
            let arg = if to_text && quoted {
                format!("CAST({text} AS VARCHAR CHARACTER SET `UTF-8`)")
            } else if to_text {
                format!("CAST({text} AS VARCHAR)")
            } else if to_bytes {
                format!("CAST({text} AS VARBINARY)")
            } else {
                text.into_owned()
            };
            format!("{name}({arg})")
        };
        let mut display = SqlDisplay::atom(render(true));
        display.diagnostic = if matches!(self, Self::Reverse | Self::Length) {
            format!("({})", render(false))
        } else {
            render(false)
        };
        let nullable = matches!(value, LiteralValue::Null {});
        let ty = graph::insert_type(
            &mut program.table.type_table,
            SqlType {
                kind,
                nullable,
                origin: Origin::Absent {},
            },
        );
        Ok(ConstantOperand {
            root: graph::append_literal(program, ty, value),
            ty,
            folded: true,
            reduction_changed: true,
            display,
        })
    }

    fn fold_text(self, text: &str) -> Result<LiteralValue, Failure> {
        Ok(match self {
            Self::Length => integer(text.encode_utf16().count()),
            Self::Octets => integer(text.len()),
            Self::Ascii => integer(usize::from(text.encode_utf16().next().unwrap_or(0))),
            Self::Md5 => LiteralValue::Character {
                value: md5_hex(text.as_bytes()),
            },
            Self::Reverse => LiteralValue::Character {
                value: text.chars().rev().collect(),
            },
            Self::InitCap => LiteralValue::Character {
                value: initcap_ascii(text),
            },
            Self::Upper | Self::Lower => {
                if !text.is_ascii() {
                    return Err(unsupported(
                        "Unicode case conversion requires the Java locale and width rules",
                    ));
                }
                LiteralValue::Character {
                    value: if matches!(self, Self::Upper) {
                        text.to_ascii_uppercase()
                    } else {
                        text.to_ascii_lowercase()
                    },
                }
            }
        })
    }
}

fn integer(n: usize) -> LiteralValue {
    LiteralValue::Integer {
        value: n.to_string(),
    }
}
