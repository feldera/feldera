//! Signed integer comparisons retain validated SQL spelling even when a cast folds.
use super::{Predicate, ProjectInput, ProjectValue, TableOperand, boolean};
use crate::{
    BinaryOperator, CastKind, Expr, Failure,
    frel::CALCITE,
    program::{
        graph::insert_type, literal::Cell, source::DeclarationTokens, table::null_cast_type,
    },
    unsupported,
};
use feldera_sql_rel_model::{
    TypeTable,
    expression_objects::ObjectPosition,
    literals::LiteralValue,
    source::Origin,
    types::{IntegerWidth, SqlType, TypeKind},
};
use sqlparser_064::ast::UnaryOperator;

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
            Expr::Cast {
                kind: kind @ (CastKind::Cast | CastKind::DoubleColon),
                expr,
                data_type,
                format: None,
            } => {
                let cell = Cell::parse(expr)?;
                let number: i64 = match &cell.value {
                    LiteralValue::Integer { value } => value.parse().expect("checked i64 literal"),
                    LiteralValue::Character { value } => value
                        .trim_matches(' ')
                        .parse()
                        .map_err(|_| unsupported("comparison cast requires runtime evaluation"))?,
                    _ => {
                        return Err(unsupported(
                            "expected integer or character comparison literal",
                        ));
                    }
                };
                let (target, spelling) = null_cast_type(data_type)?;
                let width = signed_width(&target)?;
                if !width.contains_signed(number) {
                    return Err(unsupported("comparison cast requires runtime evaluation"));
                }
                let render = |quoted| {
                    let value = cell.text.render(quoted);
                    let name = spelling.spelling(quoted);
                    match kind {
                        CastKind::Cast => format!("CAST({value} AS {name})"),
                        _ => format!("({value} :: {name})"),
                    }
                };
                (number, width, render(true), render(false))
            }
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
                let cell = Cell::parse(expr)?;
                let LiteralValue::Integer { value } = cell.value else {
                    return Err(unsupported("expected signed integer comparison literal"));
                };
                (
                    value.parse().expect("checked i64 literal"),
                    signed_width(&cell.kind)?,
                    value.clone(),
                    value,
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
    ) -> Result<(), Failure> {
        let name = width.signed_sql_name();
        self.pretty = format!("CAST({} AS {name})", self.pretty);
        self.diagnostic = format!("CAST({} AS {name})", self.diagnostic);
        let ty = integer_type(types, width, self.nullable);
        match &mut self.value {
            TableOperand::Integer { ty: literal_ty, .. } => *literal_ty = ty,
            column => {
                self.value = TableOperand::Computed(Box::new(ProjectValue::Call {
                    registry: CALCITE,
                    key: "SqlStdOperatorTable.CAST",
                    arguments: vec![column.clone()],
                    ty,
                    position: ObjectPosition::Present {
                        position: tokens.literal_position(expr)?,
                        internal: None,
                    },
                }));
            }
        }
        self.width = width;
        Ok(())
    }
}

pub(super) fn bind(
    types: &mut TypeTable,
    left: &Expr,
    op: &BinaryOperator,
    right: &Expr,
    column: &impl Fn(&Expr) -> Result<(ProjectInput, String, String), Failure>,
    tokens: &DeclarationTokens<'_>,
) -> Result<Predicate, Failure> {
    let (key, token) = match op {
        BinaryOperator::Eq => ("SqlStdOperatorTable.EQUALS", "="),
        BinaryOperator::NotEq => ("SqlStdOperatorTable.NOT_EQUALS", "<>"),
        BinaryOperator::Lt => ("SqlStdOperatorTable.LESS_THAN", "<"),
        BinaryOperator::LtEq => ("SqlStdOperatorTable.LESS_THAN_OR_EQUAL", "<="),
        BinaryOperator::Gt => ("SqlStdOperatorTable.GREATER_THAN", ">"),
        BinaryOperator::GtEq => ("SqlStdOperatorTable.GREATER_THAN_OR_EQUAL", ">="),
        _ => return Err(unsupported("predicate outside the table filter slice")),
    };
    let mut operand = |expr: &Expr| {
        let (inner, _) = crate::program::without_parentheses(expr);
        match inner {
            Expr::Identifier(_) | Expr::CompoundIdentifier(_) => {
                Operand::column(types, column(inner)?)
            }
            _ => Operand::literal(types, inner),
        }
    };
    let mut lhs = operand(left)?;
    let mut rhs = operand(right)?;
    if lhs.width.bits() < rhs.width.bits() {
        lhs.widen(types, rhs.width, left, tokens)?;
    } else if rhs.width.bits() < lhs.width.bits() {
        rhs.widen(types, lhs.width, right, tokens)?;
    }
    let pretty = format!("{} {token} {}", lhs.pretty, rhs.pretty);
    let diagnostic = format!("({} {token} {})", lhs.diagnostic, rhs.diagnostic);
    let constant = |ord: std::cmp::Ordering| {
        use BinaryOperator::*;
        match op {
            Eq => ord.is_eq(),
            NotEq => ord.is_ne(),
            Lt => ord.is_lt(),
            LtEq => ord.is_le(),
            Gt => ord.is_gt(),
            GtEq => ord.is_ge(),
            _ => unreachable!("comparison checked above"),
        }
    };
    let (key, arguments, nullable) = match (&lhs.value, &rhs.value) {
        (TableOperand::Integer { value: a, .. }, TableOperand::Integer { value: b, .. }) => {
            return Ok(Predicate::Constant {
                value: constant(a.cmp(b)),
                pretty,
                diagnostic,
            });
        }
        (TableOperand::Column(a), TableOperand::Column(b)) if a.field == b.field => {
            let equal = constant(std::cmp::Ordering::Equal);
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
    let position = ObjectPosition::user(tokens.comparison_position(left, right)?);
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
