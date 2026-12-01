//! Bind table comparisons and retain the validated SQL spelling when a cast folds.
mod collection;

use super::{Predicate, ProjectInput, ProjectValue, QuerySpelling, TableOperand, boolean};
use crate::{
    BinaryOperator, CastKind, Expr, Failure,
    frel::CALCITE,
    program::{graph::insert_type, literal::Cell, source::DeclarationTokens},
    unsupported,
};
use feldera_sql_rel_model::{
    TypeTable,
    expression_objects::ObjectPosition,
    literals::LiteralValue,
    types::{IntegerWidth, Precision, TypeKind},
};
use sqlparser_064::ast::{Spanned, UnaryOperator};

struct Operand {
    value: TableOperand,
    pretty: String,
    diagnostic: String,
}

fn signed_width(kind: &TypeKind) -> Result<IntegerWidth, Failure> {
    match kind {
        TypeKind::Integer {
            width,
            signed: true,
        } => Ok(*width),
        _ => Err(unsupported(
            "table comparison requires signed integer operands",
        )),
    }
}

impl Operand {
    fn literal(
        types: &mut TypeTable,
        expr: &Expr,
        tokens: &DeclarationTokens<'_>,
    ) -> Result<Self, Failure> {
        if let Expr::Nested(inner) = expr {
            return Self::literal(types, inner, tokens);
        }
        if let Expr::UnaryOp {
            op: UnaryOperator::Minus,
            expr,
        } = expr
            && matches!(
                crate::program::without_parentheses(expr).0,
                Expr::Cast {
                    kind: CastKind::DoubleColon,
                    ..
                }
            )
        {
            let mut inner = Self::literal(types, expr, tokens)?;
            let TableOperand::Integer { ty, ref mut value } = inner.value else {
                return Err(unsupported("expected integer negation in comparison"));
            };
            let width = signed_width(&types.types[ty.0 as usize].kind)?;
            *value = value
                .checked_neg()
                .filter(|n| width.contains_signed(*n))
                .ok_or_else(|| unsupported("integer negation outside its type"))?;
            inner.pretty = format!("- {}", inner.pretty);
            inner.diagnostic = format!("(- {})", inner.diagnostic);
            return Ok(inner);
        }
        if let Some((ty, sql)) =
            crate::program::composite_null_cast(types, &Default::default(), expr)?
        {
            return Ok(Self {
                value: TableOperand::Null(ty),
                pretty: sql.pretty,
                diagnostic: sql.diagnostic,
            });
        }
        let (value, pretty, diagnostic) =
            Cell::numeric_operand(expr)?.into_projection(types, tokens, expr)?;
        Ok(Self {
            value: value.into(),
            pretty,
            diagnostic,
        })
    }

    fn widen(
        &mut self,
        types: &mut TypeTable,
        target: &TypeKind,
        comparison_position: Option<&ObjectPosition>,
        expr: &Expr,
        tokens: &DeclarationTokens<'_>,
        spelling: QuerySpelling,
    ) -> Result<(), Failure> {
        let source = &types.types[self.value.ty().0 as usize];
        if source.kind == *target {
            return Ok(());
        }
        // Calcite inserts the unbounded VARCHAR conversion in Rex, after it
        // has rendered the validated SQL. Its cast covers the comparison.
        let rex_cast = !matches!(source.kind, TypeKind::Null {}) && comparison_position.is_some();
        let is_null = matches!(source.kind, TypeKind::Null {});
        let ty = insert_type(
            types,
            feldera_sql_rel_model::types::SqlType {
                kind: target.clone(),
                ..source.clone()
            },
        );
        if spelling == QuerySpelling::Validated && !rex_cast && !is_null {
            use feldera_sql_rel_model::type_name::{Spelling, format_type};
            let name = |quoted| {
                format_type(types, ty, Spelling::ValidatedSql { quoted }).map_err(unsupported)
            };
            self.pretty = format!("CAST({} AS {})", self.pretty, name(true)?);
            self.diagnostic = format!("CAST({} AS {})", self.diagnostic, name(false)?);
        }
        if let TableOperand::Computed(value) = &mut self.value
            && let ProjectValue::Literal {
                ty: literal_ty,
                value,
            } = value.as_mut()
        {
            if let (LiteralValue::Decimal { value }, TypeKind::Decimal { scale, .. }) =
                (value, target)
            {
                *value = value
                    .at_sql_scale(
                        *scale,
                        feldera_sql_rel_model::literals::DecimalRounding::HalfUp,
                    )
                    .ok_or_else(|| unsupported("decimal literal exceeds its comparison type"))?;
            }
            *literal_ty = ty;
            return Ok(());
        }
        if let (TableOperand::Integer { value, .. }, TypeKind::Decimal { scale, .. }) =
            (&self.value, target)
        {
            use feldera_sql_rel_model::literals::{DecimalRounding, ExactDecimal};
            let integer = ExactDecimal {
                coefficient: value.to_string(),
                scale: 0,
            };
            let value = integer
                .at_sql_scale(*scale, DecimalRounding::HalfUp)
                .ok_or_else(|| unsupported("integer literal exceeds decimal comparison type"))?;
            self.value = ProjectValue::Literal {
                ty,
                value: LiteralValue::Decimal { value },
            }
            .into();
            return Ok(());
        }
        match &mut self.value {
            TableOperand::Integer { ty: literal_ty, .. } | TableOperand::Null(literal_ty) => {
                *literal_ty = ty
            }
            column => {
                self.value = TableOperand::Computed(Box::new(ProjectValue::Call {
                    registry: CALCITE,
                    key: "SqlStdOperatorTable.CAST",
                    arguments: vec![column.clone()],
                    ty,
                    position: match crate::program::without_parentheses(expr) {
                        _ if let Some(position) = comparison_position => position.clone(),
                        (Expr::Cast { .. }, _)
                            if let TableOperand::Computed(value) = column
                                && let ProjectValue::Call { position, .. } = value.as_ref() =>
                        {
                            position.clone()
                        }
                        (Expr::Function(call), depth) => {
                            ObjectPosition::user(tokens.call_position(call.name.span(), depth)?)
                        }
                        (Expr::BinaryOp { left, right, .. }, depth) => {
                            ObjectPosition::user(tokens.arithmetic_position(left, right, depth)?)
                        }
                        _ => ObjectPosition::Present {
                            position: tokens.literal_position(expr)?,
                            internal: None,
                        },
                    },
                }));
            }
        }
        Ok(())
    }
}

fn inverse(key: &str) -> Option<&'static str> {
    Some(match key {
        "SqlStdOperatorTable.EQUALS" => "SqlStdOperatorTable.NOT_EQUALS",
        "SqlStdOperatorTable.NOT_EQUALS" => "SqlStdOperatorTable.EQUALS",
        "SqlStdOperatorTable.LESS_THAN" => "SqlStdOperatorTable.GREATER_THAN_OR_EQUAL",
        "SqlStdOperatorTable.LESS_THAN_OR_EQUAL" => "SqlStdOperatorTable.GREATER_THAN",
        "SqlStdOperatorTable.GREATER_THAN" => "SqlStdOperatorTable.LESS_THAN_OR_EQUAL",
        "SqlStdOperatorTable.GREATER_THAN_OR_EQUAL" => "SqlStdOperatorTable.LESS_THAN",
        "SqlStdOperatorTable.IS_DISTINCT_FROM" => "SqlStdOperatorTable.IS_NOT_DISTINCT_FROM",
        "SqlStdOperatorTable.IS_NOT_DISTINCT_FROM" => "SqlStdOperatorTable.IS_DISTINCT_FROM",
        _ => return None,
    })
}

/// Negating a comparison preserves its nullability. An explicit NOT supplies
/// its own source range, while a negation introduced by CASE uses the condition's.
pub(in crate::program::table) fn negate(
    mut value: ProjectValue,
    position: ObjectPosition,
    simplify: bool,
) -> ProjectValue {
    if simplify
        && let ProjectValue::Call {
            registry: CALCITE,
            key,
            position: source,
            ..
        } = &mut value
        && let Some(inverse) = inverse(key)
    {
        *key = inverse;
        *source = position;
        return value;
    }
    ProjectValue::Call {
        registry: CALCITE,
        key: "SqlStdOperatorTable.NOT",
        ty: value.ty(),
        arguments: vec![value.into()],
        position,
    }
}

/// A WHERE or WHEN clause tests for TRUE. A SELECT item must preserve UNKNOWN.
#[derive(Clone, Copy, PartialEq)]
pub(in crate::program::table) enum Context {
    Filter,
    Match,
    Scalar,
}

#[derive(Clone, Copy)]
pub(in crate::program::table) struct Comparison<'a> {
    left: &'a Expr,
    right: &'a Expr,
    key: &'static str,
    token: &'static str,
}

impl<'a> Comparison<'a> {
    pub(in crate::program::table) fn parse(expr: &'a Expr) -> Option<Self> {
        let (left, right, key, token) = match expr {
            Expr::IsDistinctFrom(left, right) => (
                left,
                right,
                "SqlStdOperatorTable.IS_DISTINCT_FROM",
                "IS DISTINCT FROM",
            ),
            Expr::IsNotDistinctFrom(left, right) => (
                left,
                right,
                "SqlStdOperatorTable.IS_NOT_DISTINCT_FROM",
                "IS NOT DISTINCT FROM",
            ),
            Expr::BinaryOp { left, op, right } => {
                let (key, token) = match op {
                    BinaryOperator::Eq => ("SqlStdOperatorTable.EQUALS", "="),
                    BinaryOperator::NotEq => ("SqlStdOperatorTable.NOT_EQUALS", "<>"),
                    BinaryOperator::Lt => ("SqlStdOperatorTable.LESS_THAN", "<"),
                    BinaryOperator::LtEq => ("SqlStdOperatorTable.LESS_THAN_OR_EQUAL", "<="),
                    BinaryOperator::Gt => ("SqlStdOperatorTable.GREATER_THAN", ">"),
                    BinaryOperator::GtEq => ("SqlStdOperatorTable.GREATER_THAN_OR_EQUAL", ">="),
                    _ => return None,
                };
                (left, right, key, token)
            }
            _ => return None,
        };
        Some(Self {
            left,
            right,
            key,
            token,
        })
    }

    pub(in crate::program::table) fn bind_in_scope(
        self,
        program: &mut feldera_sql_rel_model::program::Program,
        references: super::super::ColumnReferences,
        arithmetic: &super::super::arithmetic::Arithmetic,
        enclosing: usize,
        context: Context,
    ) -> Result<Predicate, Failure> {
        let spelling = references.spelling();
        let checkpoint = crate::program::graph::BindingCheckpoint::new(program);
        match self.bind(
            &mut program.table.type_table,
            &|expr| references.bind(expr),
            arithmetic,
            enclosing,
            spelling,
            context,
        ) {
            Err(e) if e.category == "outside_scope" => checkpoint.discard(program),
            result => return result,
        }
        let mut bind = |expr| {
            let (value, pretty, diagnostic) =
                super::super::bind_operand(program, expr, references, arithmetic.tokens)?
                    .expression;
            Ok::<_, Failure>(Operand {
                value: value.into(),
                pretty,
                diagnostic,
            })
        };
        let operands = [bind(self.left)?, bind(self.right)?];
        self.compare(
            &mut program.table.type_table,
            operands,
            arithmetic,
            enclosing,
            spelling,
            context,
        )
    }

    pub(in crate::program::table) fn bind(
        self,
        types: &mut TypeTable,
        column: &impl Fn(&Expr) -> Result<(ProjectInput, String, String), Failure>,
        arithmetic: &super::super::arithmetic::Arithmetic<'_, '_>,
        enclosing: usize,
        spelling: QuerySpelling,
        context: Context,
    ) -> Result<Predicate, Failure> {
        let tokens = arithmetic.tokens;
        let mut operand = |expr: &Expr, preceding: Option<&Expr>| {
            let (inner, enclosing) = crate::program::without_parentheses(expr);
            let (value, pretty, diagnostic) = match inner {
                Expr::Function(function) => {
                    let (name, args) = crate::scalar_args(function)?;
                    let position = tokens.call_position(function.name.span(), enclosing)?;
                    if let Some(length) = feldera_sql_rel_model::operators::CollectionLength::named(
                        &name.to_ascii_uppercase(),
                    ) {
                        let arg = crate::program::array::unary_argument(
                            length.name,
                            &args,
                            tokens,
                            &position,
                        )?;
                        let (field, pretty, diagnostic) = column(arg)?;
                        crate::program::collection_length::over_value(
                            length,
                            types,
                            (ProjectValue::Column(field), pretty, diagnostic),
                            tokens,
                            position,
                        )?
                    } else if name.eq_ignore_ascii_case("MOD") {
                        arithmetic
                            .modulo(types, &args, column, position)?
                            .expression
                    } else {
                        return Err(unsupported("unsupported comparison operand function"));
                    }
                }
                Expr::BinaryOp { left, op, right } => {
                    arithmetic
                        .infix(types, [left, right], op, column, enclosing)?
                        .expression
                }
                Expr::Identifier(_) | Expr::CompoundIdentifier(_) => {
                    let (input, pretty, diagnostic) = column(inner)?;
                    return Ok(Operand {
                        value: TableOperand::Column(input),
                        pretty,
                        diagnostic,
                    });
                }
                Expr::Cast { .. } if !arithmetic.reduce_constants => {
                    let Some((value, pretty, diagnostic)) =
                        arithmetic.text_cast(types, inner, enclosing, preceding)?
                    else {
                        return Operand::literal(types, inner, tokens);
                    };
                    return Ok(Operand {
                        value,
                        pretty,
                        diagnostic,
                    });
                }
                Expr::UnaryOp { expr, .. }
                    if !arithmetic.reduce_constants
                        && matches!(
                            crate::program::without_parentheses(expr).0,
                            Expr::Cast { .. }
                        ) =>
                {
                    return Err(unsupported("unreduced negated cast in comparison"));
                }
                _ => return Operand::literal(types, inner, tokens),
            };
            Ok(Operand {
                value: value.into(),
                pretty,
                diagnostic,
            })
        };
        let operands = [
            operand(self.left, None)?,
            operand(self.right, Some(self.left))?,
        ];
        self.compare(types, operands, arithmetic, enclosing, spelling, context)
    }

    fn compare(
        self,
        types: &mut TypeTable,
        [mut lhs, mut rhs]: [Operand; 2],
        arithmetic: &super::super::arithmetic::Arithmetic,
        enclosing: usize,
        spelling: QuerySpelling,
        context: Context,
    ) -> Result<Predicate, Failure> {
        let Self {
            left,
            right,
            key,
            token,
        } = self;
        let tokens = arithmetic.tokens;
        let left_type = &types.types[lhs.value.ty().0 as usize];
        let right_type = &types.types[rhs.value.ty().0 as usize];
        let left_nullable = left_type.nullable;
        let right_nullable = right_type.nullable;
        let comparison_range = tokens.arithmetic_position(left, right, enclosing)?;
        let position = ObjectPosition::user(comparison_range.clone());
        let dynamic = |v: &TableOperand| {
            matches!(v, TableOperand::Column(_))
                || matches!(v,TableOperand::Computed(v) if matches!(v.as_ref(), ProjectValue::Call { .. } | ProjectValue::Function { .. } | ProjectValue::Constant(_)))
        };
        let has_column = dynamic(&lhs.value) || dynamic(&rhs.value);
        let has_null = matches!(lhs.value, TableOperand::Null(_))
            || matches!(rhs.value, TableOperand::Null(_));
        let null_safe = matches!(token, "IS DISTINCT FROM" | "IS NOT DISTINCT FROM");
        let common = match (&left_type.kind, &right_type.kind) {
            (TypeKind::Row { .. }, TypeKind::Row { .. }) if left_type.kind == right_type.kind => {
                return Err(crate::program::equality::row_comparison_error(
                    tokens,
                    comparison_range,
                    token,
                    true,
                ));
            }
            (left, right)
                if let Some(common) = left.common_numeric_operand(right)
                    && (has_column
                        || matches!(
                            common,
                            TypeKind::Integer { signed: true, .. } | TypeKind::Decimal { .. }
                        )) =>
            {
                common.clone()
            }
            (left, right)
                if (has_column
                    || null_safe
                    || has_null
                    || matches!(left, TypeKind::Boolean {} | TypeKind::Decimal { .. }))
                    && left == right
                    && left.supports_direct_comparison() =>
            {
                left.clone()
            }
            (TypeKind::Null {}, other) | (other, TypeKind::Null {})
                if (has_column || null_safe || has_null) && other.supports_direct_comparison() =>
            {
                other.clone()
            }
            (left, right)
                if (matches!(left, TypeKind::Decimal { .. })
                    || matches!(right, TypeKind::Decimal { .. }))
                    && left.decimal_dimensions().is_some()
                    && right.decimal_dimensions().is_some() =>
            {
                let mut kind = left.clone();
                crate::program::literal_type::widen(&mut kind, right)?;
                kind
            }
            (left @ TypeKind::Character { .. }, right @ TypeKind::Character { .. })
            | (left @ TypeKind::Binary { .. }, right @ TypeKind::Binary { .. })
            | (left @ TypeKind::Time { .. }, right @ TypeKind::Time { .. })
            | (left @ TypeKind::Timestamp { .. }, right @ TypeKind::Timestamp { .. })
                if has_column =>
            {
                let mut kind = left.clone();
                crate::program::literal_type::widen(&mut kind, right)?;
                kind
            }
            _ => {
                return Err(unsupported(
                    "comparison requires compatible scalar operands",
                ));
            }
        };
        let same_type = lhs.value.ty() == rhs.value.ty();
        let text_conversion = matches!(
            common,
            TypeKind::Character {
                fixed: false,
                length: Precision::Unspecified,
                ..
            }
        ) && matches!(left_type.kind, TypeKind::Character { .. })
            && matches!(right_type.kind, TypeKind::Character { .. });
        let equality = null_safe || matches!(token, "=" | "<>");
        let collection = matches!(common, TypeKind::Map { .. } | TypeKind::Array { .. });
        let common = if collection {
            let ty = if matches!(left_type.kind, TypeKind::Null {}) {
                rhs.value.ty()
            } else {
                lhs.value.ty()
            };
            let (normalized, has_row) = collection::comparison_type(types, ty)?;
            if has_row && !equality {
                return Err(crate::program::equality::row_comparison_error(
                    tokens,
                    comparison_range,
                    token,
                    false,
                ));
            }
            normalized
        } else {
            common
        };
        if !text_conversion || equality {
            let rex_position = (text_conversion || collection && same_type).then_some(&position);
            lhs.widen(types, &common, rex_position, left, tokens, spelling)?;
            rhs.widen(types, &common, rex_position, right, tokens, spelling)?;
        }
        let parenthesize =
            |operand: &Expr, pretty: String| match crate::program::without_parentheses(operand).0 {
                Expr::UnaryOp {
                    op: UnaryOperator::Not,
                    ..
                }
                | Expr::BinaryOp {
                    op: BinaryOperator::And | BinaryOperator::Or,
                    ..
                } => format!("({pretty})"),
                _ => pretty,
            };
        let pretty = format!(
            "{} {token} {}",
            parenthesize(left, lhs.pretty),
            parenthesize(right, rhs.pretty)
        );
        let diagnostic = format!("({} {token} {})", lhs.diagnostic, rhs.diagnostic);
        if arithmetic.reduce_constants
            && let (Some(left), Some(right)) = (
                boolean_literal(types, &lhs.value),
                boolean_literal(types, &rhs.value),
            )
        {
            let result = if null_safe {
                Some((left == right) == (token == "IS NOT DISTINCT FROM"))
            } else {
                left.zip(right).and_then(|(l, r)| compare(key, l.cmp(&r)))
            };
            if let Some(value) = result {
                return Ok(Predicate::Constant {
                    value,
                    pretty,
                    diagnostic,
                });
            }
        }
        if arithmetic.reduce_constants
            && let (Some(left), Some(right)) =
                (decimal_literal(&lhs.value), decimal_literal(&rhs.value))
            && let Some(order) = feldera_sql_rel_model::literals::compare_scalars(left, right)
        {
            let value = if null_safe {
                order.is_eq() == (token == "IS NOT DISTINCT FROM")
            } else {
                compare(key, order).expect("comparison operator")
            };
            return Ok(Predicate::Constant {
                value,
                pretty,
                diagnostic,
            });
        }
        if null_safe {
            return Ok(Predicate::Expression {
                value: ProjectValue::Call {
                    registry: CALCITE,
                    key,
                    arguments: vec![lhs.value, rhs.value],
                    ty: insert_type(types, boolean(false)),
                    position,
                },
                pretty,
                diagnostic,
            });
        }
        if matches!(lhs.value, TableOperand::Null(_)) || matches!(rhs.value, TableOperand::Null(_))
        {
            if context == Context::Filter {
                return Ok(if arithmetic.reduce_constants {
                    Predicate::Constant {
                        value: false,
                        pretty,
                        diagnostic,
                    }
                } else {
                    Predicate::Expression {
                        value: super::conjunction::literal(types, false),
                        pretty,
                        diagnostic,
                    }
                });
            }
            if arithmetic.reduce_constants {
                return Ok(Predicate::Expression {
                    value: ProjectValue::Null(insert_type(types, boolean(true))),
                    pretty,
                    diagnostic,
                });
            }
        }
        if arithmetic.reduce_constants
            && let Some(value) = simplify_boolean(key, &lhs.value, &rhs.value, types)
        {
            return Ok(match value {
                ProjectValue::Literal {
                    value: LiteralValue::Boolean { value },
                    ..
                } => Predicate::Constant {
                    value,
                    pretty,
                    diagnostic,
                },
                value => Predicate::Expression {
                    value,
                    pretty,
                    diagnostic,
                },
            });
        }
        let (key, arguments, nullable) = match (&lhs.value, &rhs.value) {
            (TableOperand::Integer { value: a, .. }, TableOperand::Integer { value: b, .. })
                if arithmetic.reduce_constants =>
            {
                return Ok(Predicate::Constant {
                    value: compare(key, a.cmp(b)).expect("bound comparison"),
                    pretty,
                    diagnostic,
                });
            }
            (a, b) if arithmetic.reduce_constants && super::conjunction::same_operand(a, b) => {
                let equal = compare(key, std::cmp::Ordering::Equal).expect("bound comparison");
                if left_nullable && context == Context::Scalar {
                    let ty = insert_type(types, boolean(true));
                    let test = ProjectValue::Call {
                        registry: CALCITE,
                        key: if equal {
                            "SqlStdOperatorTable.IS_NOT_NULL"
                        } else {
                            "SqlStdOperatorTable.IS_NULL"
                        },
                        arguments: vec![lhs.value],
                        ty: insert_type(types, boolean(false)),
                        position: position.clone(),
                    };
                    return Ok(Predicate::Expression {
                        value: ProjectValue::Call {
                            registry: CALCITE,
                            key: if equal {
                                "SqlStdOperatorTable.OR"
                            } else {
                                "SqlStdOperatorTable.AND"
                            },
                            arguments: vec![TableOperand::Null(ty), test.into()],
                            ty,
                            position,
                        },
                        pretty,
                        diagnostic,
                    });
                }
                if !equal || !left_nullable {
                    return Ok(Predicate::Constant {
                        value: equal,
                        pretty,
                        diagnostic,
                    });
                }
                ("SqlStdOperatorTable.IS_NOT_NULL", vec![lhs.value], false)
            }
            _ => (
                key,
                vec![lhs.value, rhs.value],
                left_nullable || right_nullable,
            ),
        };
        Ok(Predicate::Expression {
            value: ProjectValue::Call {
                registry: CALCITE,
                key,
                arguments,
                ty: insert_type(types, boolean(nullable)),
                position,
            },
            pretty,
            diagnostic,
        })
    }
}

pub(in crate::program) fn constant(
    program: &mut feldera_sql_rel_model::program::Program,
    expression: &Expr,
    tokens: &DeclarationTokens,
    enclosing: usize,
    fold: bool,
) -> Result<Option<crate::program::ConstantOperand>, Failure> {
    use crate::program::{ConstantOperand, graph::compose_expression, source::SqlDisplay};
    let Some(comparison) = Comparison::parse(expression) else {
        return Ok(None);
    };
    if ![comparison.left, comparison.right].into_iter().all(|arg| {
        Cell::numeric_operand(crate::program::without_parentheses(arg).0).is_ok_and(|cell| {
            matches!(
                cell.kind,
                TypeKind::Integer { signed: true, .. } | TypeKind::Decimal { .. }
            )
        })
    }) {
        return Ok(None);
    }
    let types = &mut program.table.type_table;
    let arithmetic = super::super::arithmetic::Arithmetic {
        tokens,
        reduce_constants: fold,
    };
    let predicate = comparison.bind(
        types,
        &|_| Err(unsupported("expected an integer literal")),
        &arithmetic,
        enclosing,
        QuerySpelling::Validated,
        Context::Scalar,
    )?;
    let (value, pretty, diagnostic) = predicate.into_scalar(types);
    let folded = matches!(value, ProjectValue::Literal { .. });
    Ok(Some(ConstantOperand {
        ty: value.ty(),
        root: compose_expression(program, &value, &[]),
        folded,
        reduction_changed: folded,
        display: SqlDisplay::scalar(pretty, diagnostic),
    }))
}

fn decimal_literal(operand: &TableOperand) -> Option<&LiteralValue> {
    if let TableOperand::Computed(value) = operand
        && let ProjectValue::Literal {
            value: value @ LiteralValue::Decimal { .. },
            ..
        } = value.as_ref()
    {
        return Some(value);
    }
    None
}

/// Read a Boolean literal through a cast that only changes its nullability.
fn boolean_literal(types: &TypeTable, operand: &TableOperand) -> Option<Option<bool>> {
    match operand {
        TableOperand::Null(_) => Some(None),
        TableOperand::Computed(value) => match value.as_ref() {
            ProjectValue::Call {
                key: "SqlStdOperatorTable.CAST",
                arguments,
                ty,
                ..
            } if matches!(types.types[ty.0 as usize].kind, TypeKind::Boolean {})
                && let [arg] = arguments.as_slice()
                && matches!(types.types[arg.ty().0 as usize].kind, TypeKind::Boolean {}) =>
            {
                boolean_literal(types, arg)
            }
            ProjectValue::Literal {
                value: LiteralValue::Boolean { value },
                ..
            } => Some(Some(*value)),
            ProjectValue::Literal {
                value: LiteralValue::Null {},
                ..
            } => Some(None),
            _ => None,
        },
        _ => None,
    }
}

/// Evaluating at both Boolean endpoints gives either the original input,
/// its negation, or a constant. The last rewrite requires a non-null input.
fn simplify_boolean(
    key: &str,
    lhs: &TableOperand,
    rhs: &TableOperand,
    types: &TypeTable,
) -> Option<ProjectValue> {
    let (column, literal, reverse) = match (lhs, rhs) {
        (TableOperand::Column(c), TableOperand::Computed(literal)) => (c, literal, false),
        (TableOperand::Computed(literal), TableOperand::Column(c)) => (c, literal, true),
        _ => return None,
    };
    let ProjectValue::Literal {
        value: LiteralValue::Boolean { value },
        ..
    } = literal.as_ref()
    else {
        return None;
    };
    let evaluate = |input: bool| {
        let order = input.cmp(value);
        compare(key, if reverse { order.reverse() } else { order })
    };
    match (evaluate(false)?, evaluate(true)?) {
        (false, true) => Some(ProjectValue::Column(*column)),
        (true, false) => Some(ProjectValue::Call {
            registry: CALCITE,
            key: "SqlStdOperatorTable.NOT",
            arguments: vec![TableOperand::Column(*column)],
            ty: column.ty,
            position: ObjectPosition::Absent {},
        }),
        (value, _) if !types.types[column.ty.0 as usize].nullable => Some(ProjectValue::Literal {
            ty: column.ty,
            value: LiteralValue::Boolean { value },
        }),
        _ => None,
    }
}

fn compare(key: &str, ordering: std::cmp::Ordering) -> Option<bool> {
    Some(match key {
        "SqlStdOperatorTable.EQUALS" => ordering.is_eq(),
        "SqlStdOperatorTable.NOT_EQUALS" => ordering.is_ne(),
        "SqlStdOperatorTable.LESS_THAN" => ordering.is_lt(),
        "SqlStdOperatorTable.LESS_THAN_OR_EQUAL" => ordering.is_le(),
        "SqlStdOperatorTable.GREATER_THAN" => ordering.is_gt(),
        "SqlStdOperatorTable.GREATER_THAN_OR_EQUAL" => ordering.is_ge(),
        _ => return None,
    })
}

/// FILTER wraps a nullable comparison in IS TRUE before projection merging.
pub(in crate::program::table) fn evaluate_known(
    types: &mut TypeTable,
    value: &ProjectValue,
    known: &impl Fn(u32) -> Option<super::super::constants::KnownValue>,
) -> Option<ProjectValue> {
    use super::super::constants::{KnownValue, as_output};
    let ProjectValue::Call {
        key, arguments, ty, ..
    } = value
    else {
        return None;
    };
    let (inner, truth_test) = match (*key, arguments.as_slice()) {
        ("SqlStdOperatorTable.IS_TRUE", [TableOperand::Computed(inner)]) => (inner.as_ref(), true),
        _ => (value, false),
    };
    let ProjectValue::Call { key, arguments, .. } = inner else {
        return None;
    };
    let [left, right] = arguments.as_slice() else {
        return None;
    };
    // SUBQUERY projection merging can expose a single required operand even
    // when the other operand still comes from a row.
    compare(key, std::cmp::Ordering::Equal)?;
    let number = |operand: &TableOperand| match operand {
        TableOperand::Integer { ty, value } => Some(KnownValue::Integer {
            ty: *ty,
            value: *value,
        }),
        TableOperand::Column(c) => known(c.field),
        TableOperand::Null(ty) => Some(KnownValue::Null(*ty)),
        _ => None,
    };
    let (left_number, right_number) = (number(left), number(right));
    let result = match (&left_number, &right_number) {
        (Some(KnownValue::Null(_)), _) | (_, Some(KnownValue::Null(_))) => {
            if !truth_test {
                return Some(ProjectValue::Null(*ty));
            }
            false
        }
        (
            Some(KnownValue::Integer { value: a, .. }),
            Some(KnownValue::Integer { value: b, .. }),
        ) => compare(key, a.cmp(b))?,
        _ if truth_test => {
            let argument = |operand: &TableOperand, number: Option<KnownValue>| {
                number.map_or_else(|| operand.clone(), KnownValue::operand)
            };
            let operands = vec![argument(left, left_number), argument(right, right_number)];
            if operands
                .iter()
                .any(|op| types.types[op.ty().0 as usize].nullable)
            {
                return None;
            }
            let mut comparison = inner.clone();
            if let ProjectValue::Call {
                arguments,
                ty: comparison_ty,
                ..
            } = &mut comparison
            {
                *arguments = operands;
                *comparison_ty = *ty;
            }
            return Some(comparison);
        }
        _ => return None,
    };
    let literal = ProjectValue::Literal {
        ty: insert_type(types, boolean(false)),
        value: LiteralValue::Boolean { value: result },
    };
    Some(as_output(&literal.into(), *ty))
}
