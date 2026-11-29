//! Signed integer comparisons retain validated SQL spelling even when a cast folds.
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
    source::Origin,
    types::{IntegerWidth, SqlType, TypeKind},
};
use sqlparser_064::ast::{Spanned, UnaryOperator};

struct Operand {
    value: TableOperand,
    width: IntegerWidth,
    nullable: bool,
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

fn integer_type(
    types: &mut TypeTable,
    width: IntegerWidth,
    nullable: bool,
) -> feldera_sql_rel_model::TypeId {
    insert_type(
        types,
        SqlType {
            origin: Origin::Absent {},
            kind: TypeKind::Integer {
                width,
                signed: true,
            },
            nullable,
        },
    )
}

impl Operand {
    fn column(
        types: &TypeTable,
        (column, pretty, diagnostic): (ProjectInput, String, String),
    ) -> Result<Self, Failure> {
        let ty = &types.types[column.ty.0 as usize];
        Ok(Self {
            value: TableOperand::Column(column),
            width: signed_width(&ty.kind)?,
            nullable: ty.nullable,
            pretty,
            diagnostic,
        })
    }

    fn literal(types: &mut TypeTable, expr: &Expr) -> Result<Self, Failure> {
        if let Expr::Nested(inner) = expr {
            return Self::literal(types, inner);
        }
        let (number, width, pretty, diagnostic) = match expr {
            Expr::UnaryOp {
                op: UnaryOperator::Minus,
                expr,
            } if matches!(
                crate::program::without_parentheses(expr).0,
                Expr::Cast {
                    kind: CastKind::DoubleColon,
                    ..
                }
            ) =>
            {
                let mut inner = Self::literal(types, expr)?;
                let TableOperand::Integer { ref mut value, .. } = inner.value else {
                    unreachable!()
                };
                *value = value
                    .checked_neg()
                    .filter(|n| inner.width.contains_signed(*n))
                    .ok_or_else(|| unsupported("integer negation outside its type"))?;
                inner.pretty = format!("- {}", inner.pretty);
                inner.diagnostic = format!("(- {})", inner.diagnostic);
                return Ok(inner);
            }
            _ => {
                let cell = Cell::numeric_operand(expr)?;
                let LiteralValue::Integer { value } = cell.value else {
                    return Err(unsupported("expected signed integer comparison literal"));
                };
                (
                    value.parse().expect("checked i64 literal"),
                    signed_width(&cell.kind)?,
                    cell.text.render(true).into_owned(),
                    cell.text.render(false).into_owned(),
                )
            }
        };
        Ok(Self {
            value: TableOperand::Integer {
                ty: integer_type(types, width, false),
                value: number,
            },
            pretty,
            diagnostic,
            width,
            nullable: false,
        })
    }

    fn widen(
        &mut self,
        types: &mut TypeTable,
        width: IntegerWidth,
        expr: &Expr,
        tokens: &DeclarationTokens<'_>,
        spelling: QuerySpelling,
    ) -> Result<(), Failure> {
        if spelling == QuerySpelling::Validated {
            let name = width.signed_sql_name();
            self.pretty = format!("CAST({} AS {name})", self.pretty);
            self.diagnostic = format!("CAST({} AS {name})", self.diagnostic);
        }
        let ty = integer_type(types, width, self.nullable);
        match &mut self.value {
            TableOperand::Integer { ty: literal_ty, .. } => *literal_ty = ty,
            column => {
                self.value = TableOperand::Computed(Box::new(ProjectValue::Call {
                    registry: CALCITE,
                    key: "SqlStdOperatorTable.CAST",
                    arguments: vec![column.clone()],
                    ty,
                    position: match crate::program::without_parentheses(expr) {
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
        self.width = width;
        Ok(())
    }
}

/// A WHERE or WHEN clause tests for TRUE. A SELECT item must preserve UNKNOWN.
#[derive(Clone, Copy, PartialEq)]
pub(in crate::program::table) enum Context {
    Match,
    Scalar,
}

pub(in crate::program::table) struct Comparison<'a> {
    left: &'a Expr,
    right: &'a Expr,
    key: &'static str,
    token: &'static str,
}

impl<'a> Comparison<'a> {
    pub(in crate::program::table) fn parse(expr: &'a Expr) -> Option<Self> {
        let Expr::BinaryOp { left, op, right } = expr else {
            return None;
        };
        let (key, token) = match op {
            BinaryOperator::Eq => ("SqlStdOperatorTable.EQUALS", "="),
            BinaryOperator::NotEq => ("SqlStdOperatorTable.NOT_EQUALS", "<>"),
            BinaryOperator::Lt => ("SqlStdOperatorTable.LESS_THAN", "<"),
            BinaryOperator::LtEq => ("SqlStdOperatorTable.LESS_THAN_OR_EQUAL", "<="),
            BinaryOperator::Gt => ("SqlStdOperatorTable.GREATER_THAN", ">"),
            BinaryOperator::GtEq => ("SqlStdOperatorTable.GREATER_THAN_OR_EQUAL", ">="),
            _ => return None,
        };
        Some(Self {
            left,
            right,
            key,
            token,
        })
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
        let Self {
            left,
            right,
            key,
            token,
        } = self;
        let tokens = arithmetic.tokens;
        let mut operand = |expr: &Expr, preceding: Option<&Expr>| {
            let (inner, enclosing) = crate::program::without_parentheses(expr);
            let (value, pretty, diagnostic) = match inner {
                Expr::Function(function) => {
                    let (name, args) = crate::scalar_args(function)?;
                    if !name.eq_ignore_ascii_case("MOD") {
                        return Err(unsupported("unsupported comparison operand function"));
                    }
                    arithmetic
                        .modulo(
                            types,
                            &args,
                            column,
                            tokens.call_position(function.name.span(), enclosing)?,
                        )?
                        .expression
                }
                Expr::BinaryOp { left, op, right } => {
                    arithmetic
                        .infix(types, [left, right], op, column, enclosing)?
                        .expression
                }
                Expr::Identifier(_) | Expr::CompoundIdentifier(_) => {
                    return Operand::column(types, column(inner)?);
                }
                Expr::Cast { .. } if !arithmetic.reduce_constants => {
                    let Some((value, pretty, diagnostic)) =
                        arithmetic.text_cast(types, inner, enclosing, preceding)?
                    else {
                        return Operand::literal(types, inner);
                    };
                    return Ok(Operand {
                        width: signed_width(&types.types[value.ty().0 as usize].kind)?,
                        nullable: false,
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
                _ => return Operand::literal(types, inner),
            };
            let result = &types.types[value.ty().0 as usize];
            Ok(Operand {
                width: signed_width(&result.kind)?,
                nullable: result.nullable,
                value: value.into(),
                pretty,
                diagnostic,
            })
        };
        let mut lhs = operand(left, None)?;
        let mut rhs = operand(right, Some(left))?;
        if lhs.width.bits() < rhs.width.bits() {
            lhs.widen(types, rhs.width, left, tokens, spelling)?;
        } else if rhs.width.bits() < lhs.width.bits() {
            rhs.widen(types, lhs.width, right, tokens, spelling)?;
        }
        let pretty = format!("{} {token} {}", lhs.pretty, rhs.pretty);
        let diagnostic = format!("({} {token} {})", lhs.diagnostic, rhs.diagnostic);
        let position = ObjectPosition::user(tokens.arithmetic_position(left, right, enclosing)?);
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
                if lhs.nullable && context == Context::Scalar {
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
                if !equal || !lhs.nullable {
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
                lhs.nullable || rhs.nullable,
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
        Cell::numeric_operand(crate::program::without_parentheses(arg).0)
            .is_ok_and(|cell| matches!(cell.kind, TypeKind::Integer { signed: true, .. }))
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
    let result = match (left_number, right_number) {
        (Some(KnownValue::Null(_)), _) | (_, Some(KnownValue::Null(_))) => {
            if !truth_test {
                return Some(ProjectValue::Null(*ty));
            }
            false
        }
        (
            Some(KnownValue::Integer { value: a, .. }),
            Some(KnownValue::Integer { value: b, .. }),
        ) => compare(key, a.cmp(&b))?,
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
