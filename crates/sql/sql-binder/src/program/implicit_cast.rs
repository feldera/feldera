//! Implicit argument casts shared by constant and table projections.

use crate::{
    Expr, Failure,
    frel::CALCITE,
    program::{
        ConstantFolding, ConstantOperand,
        graph::{self, ProjectValue, TableOperand},
        source::DeclarationTokens,
    },
};
use feldera_sql_rel_model::{
    TypeId, TypeTable,
    expression_objects::ObjectKind,
    literals::{LiteralValue, date_to_text, time_to_text},
    operators::{JsonFunction, RuntimeFunction},
    program::Program,
    types::{IntegerWidth, Precision, SqlType, TimeZone, TypeKind},
};

/// Retain the original argument when a sibling can cancel project-wide folding.
pub(super) enum ArgumentReduction {
    Unchanged,
    Folded(TableOperand),
    Failed,
}

#[derive(Clone, Copy)]
pub(super) enum ImplicitCast {
    Varchar,
    BinaryInput,
    SequenceBound,
    DivisionOperand,
}

impl ImplicitCast {
    pub(super) fn for_function(function: RuntimeFunction) -> Option<Self> {
        match function {
            RuntimeFunction::Json(JsonFunction::Parse | JsonFunction::TryParse) => {
                Some(Self::Varchar)
            }
            RuntimeFunction::BinaryText(_) => Some(Self::BinaryInput),
            RuntimeFunction::Sequence => Some(Self::SequenceBound),
            RuntimeFunction::DivNull => Some(Self::DivisionOperand),
            _ => None,
        }
    }

    /// When a character argument triggers numeric coercion, validated SQL
    /// also displays a cast on a bare NULL sibling. Rex keeps that NULL untyped.
    pub(super) fn casts_null_siblings(
        self,
        types: &TypeTable,
        mut args: impl Iterator<Item = TypeId>,
    ) -> bool {
        matches!(self, Self::SequenceBound | Self::DivisionOperand)
            && args.any(|id| matches!(types.types[id.0 as usize].kind, TypeKind::Character { .. }))
    }

    fn target(self, types: &mut TypeTable, input: TypeId) -> Option<TypeId> {
        let source = &types.types[input.0 as usize];
        let target = match self {
            Self::Varchar => {
                let result = SqlType::varchar(source.nullable);
                if matches!(
                    source.kind,
                    TypeKind::Character { .. } | TypeKind::Variant {}
                ) || !source.kind.supports_column_cast_to(&result.kind)
                {
                    return None;
                }
                result
            }
            Self::BinaryInput if matches!(source.kind, TypeKind::Character { .. }) => SqlType {
                kind: TypeKind::Binary {
                    fixed: false,
                    length: Precision::Unspecified,
                },
                ..source.clone()
            },
            Self::SequenceBound if matches!(source.kind, TypeKind::Character { .. }) => {
                SqlType::signed_integer(IntegerWidth::I64, source.nullable)
            }
            Self::DivisionOperand if matches!(source.kind, TypeKind::Character { .. }) => SqlType {
                kind: TypeKind::DEFAULT_NUMERIC,
                ..source.clone()
            },
            Self::BinaryInput | Self::SequenceBound | Self::DivisionOperand => return None,
        };
        Some(graph::insert_type(types, target))
    }

    pub(super) fn display(self, pretty: &mut String, diagnostic: &mut String) {
        let (sql, diag) = match self {
            Self::BinaryInput => ("VARBINARY", "VARBINARY"),
            Self::Varchar => ("VARCHAR CHARACTER SET `UTF-8`", "VARCHAR"),
            Self::SequenceBound => ("BIGINT", "BIGINT"),
            Self::DivisionOperand => ("DECIMAL(38, 19)", "DECIMAL(38, 19)"),
        };
        *pretty = format!("CAST({pretty} AS {sql})");
        *diagnostic = format!("CAST({diagnostic} AS {diag})");
    }

    fn literal(
        self,
        kind: &TypeKind,
        literal: &LiteralValue,
        batch: ConstantFolding<'_>,
    ) -> Option<(LiteralValue, bool)> {
        let optimize = matches!(batch, ConstantFolding::Enabled(_));
        match (self, literal) {
            (_, LiteralValue::Null {}) => Some((LiteralValue::Null {}, false)),
            (Self::SequenceBound, LiteralValue::Character { value }) => {
                let ConstantFolding::Enabled(failed) = batch else {
                    return None;
                };
                match value.trim_matches(|c| c <= ' ').parse::<i64>() {
                    Ok(n) => Some((
                        LiteralValue::Integer {
                            value: n.to_string(),
                        },
                        true,
                    )),
                    Err(_) => {
                        failed.set(true);
                        None
                    }
                }
            }
            (Self::BinaryInput, LiteralValue::Character { value }) if optimize => Some((
                LiteralValue::Binary {
                    value: crate::program::string_cast::encoded_bytes(kind, value)?,
                },
                true,
            )),
            (Self::Varchar, _) => varchar_literal(kind, literal, optimize),
            _ => None,
        }
    }
}

/// NULL and whole-second times convert during SQL-to-Rex conversion. DATE,
/// integer and Boolean literals convert in the project-wide reduction.
fn varchar_literal(
    input: &TypeKind,
    literal: &LiteralValue,
    reduce: bool,
) -> Option<(LiteralValue, bool)> {
    let clock = |nanos: u64| {
        let (TypeKind::Time {
            precision: Precision::Specified(p),
            zone: TimeZone::None,
        }
        | TypeKind::Timestamp {
            precision: Precision::Specified(p),
            zone: TimeZone::None,
        }) = input
        else {
            return None;
        };
        if !nanos.is_multiple_of(1_000_000_000) {
            return None;
        }
        time_to_text(nanos, *p)
    };
    let value = match literal {
        LiteralValue::Integer { value } if reduce => value.clone(),
        LiteralValue::Boolean { value } if reduce => if *value { "TRUE" } else { "FALSE" }.into(),
        LiteralValue::Date { epoch_days } if reduce => date_to_text(*epoch_days)?,
        LiteralValue::Time {
            nanoseconds_since_midnight,
        } => clock(*nanoseconds_since_midnight)?,
        LiteralValue::Timestamp {
            epoch_days,
            nanoseconds_since_midnight,
        } => format!(
            "{} {}",
            date_to_text(*epoch_days)?,
            clock(*nanoseconds_since_midnight)?
        ),
        _ => return None,
    };
    let reduced_in_batch = matches!(
        literal,
        LiteralValue::Date { .. } | LiteralValue::Boolean { .. } | LiteralValue::Integer { .. }
    );
    Some((LiteralValue::Character { value }, reduced_in_batch))
}

impl ImplicitCast {
    pub(super) fn coerce_constant(
        self,
        program: &mut Program,
        value: &mut ConstantOperand,
        tokens: &DeclarationTokens,
        expr: &Expr,
        batch: ConstantFolding<'_>,
        render_cast: bool,
    ) -> Result<(), Failure> {
        let Some(ty) = self.target(&mut program.table.type_table, value.ty) else {
            return Ok(());
        };
        let argument = &mut program.expressions.expressions[value.root.0 as usize];
        let input = &program.table.type_table.types[value.ty.0 as usize].kind;
        if let ObjectKind::Literal { literal } = &mut argument.kind
            && let Some((text, reduced)) = self.literal(input, &literal.value, batch)
        {
            value.reduction_changed |= reduced;
            literal.value = text;
            literal.ty = ty;
            argument.ty = ty;
        } else {
            let position = tokens.implicit_cast_position(expr)?;
            value.root = graph::append_calcite_call(
                program,
                "SqlStdOperatorTable.CAST",
                vec![value.root],
                ty,
                position.clone(),
            );
            if matches!(self, Self::DivisionOperand) {
                value.root = graph::append_calcite_call(
                    program,
                    "SqlStdOperatorTable.CAST",
                    vec![value.root],
                    ty,
                    position,
                );
            }
        }
        value.ty = ty;
        if render_cast {
            self.display(&mut value.display.pretty, &mut value.display.diagnostic);
        }
        Ok(())
    }

    pub(super) fn coerce_table(
        self,
        types: &mut TypeTable,
        (arg, pretty, diagnostic): &mut (TableOperand, String, String),
        tokens: &DeclarationTokens,
        expr: &Expr,
        optimize: bool,
        render_cast: bool,
    ) -> Result<ArgumentReduction, Failure> {
        let Some(ty) = self.target(types, arg.ty()) else {
            return Ok(ArgumentReduction::Unchanged);
        };
        if render_cast {
            self.display(pretty, diagnostic);
        }
        let position = tokens.implicit_cast_position(expr)?;
        let input = std::mem::replace(arg, TableOperand::Null(ty));
        let kind = &types.types[input.ty().0 as usize].kind;
        let failed = std::cell::Cell::new(false);
        let batch = if optimize {
            ConstantFolding::Enabled(&failed)
        } else {
            ConstantFolding::Disabled
        };
        let folded = match &input {
            TableOperand::Null(_) => Some((LiteralValue::Null {}, false)),
            TableOperand::Integer { value, .. } => self.literal(
                kind,
                &LiteralValue::Integer {
                    value: value.to_string(),
                },
                batch,
            ),
            TableOperand::Computed(value) => match value.as_ref() {
                ProjectValue::Literal { value, .. } => self.literal(kind, value, batch),
                _ => None,
            },
            _ => None,
        };
        let cast = ProjectValue::Call {
            registry: CALCITE,
            key: "SqlStdOperatorTable.CAST",
            arguments: vec![input],
            ty,
            position: position.clone(),
        };
        let cast = if matches!(self, Self::DivisionOperand) {
            cast.annotate_decimal(position)
        } else {
            cast
        }
        .into();
        Ok(if let Some((value, in_batch)) = folded {
            *arg = ProjectValue::Literal { ty, value }.into();
            if in_batch {
                ArgumentReduction::Folded(cast)
            } else {
                ArgumentReduction::Unchanged
            }
        } else {
            *arg = cast;
            if failed.get() {
                ArgumentReduction::Failed
            } else {
                ArgumentReduction::Unchanged
            }
        })
    }
}
