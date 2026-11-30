//! Comparisons of fields from opposite inputs stay in the join condition.
//! BETWEEN expands to two inclusive comparisons at the original SQL position.
use super::TableOperand;
use super::{
    DeclarationTokens, Expr, Failure, Field, Program, ProjectInput, ProjectValue, QueryText, Term,
    boolean, insert_type, render_column, resolve, unsupported, without_parentheses,
};
use crate::{Spanned, frel::CALCITE};
use feldera_sql_rel_model::{
    expression_objects::ObjectPosition, relation_metadata::Coordinates, types::TypeKind,
};
use sqlparser_064::ast::{BetweenSymmetry, BinaryOperator};

#[derive(Clone, Copy)]
enum Order {
    Less,
    LessEqual,
    Greater,
    GreaterEqual,
}

impl Order {
    fn operator(self) -> (&'static str, &'static str) {
        match self {
            Self::Less => ("<", "SqlStdOperatorTable.LESS_THAN"),
            Self::LessEqual => ("<=", "SqlStdOperatorTable.LESS_THAN_OR_EQUAL"),
            Self::Greater => (">", "SqlStdOperatorTable.GREATER_THAN"),
            Self::GreaterEqual => (">=", "SqlStdOperatorTable.GREATER_THAN_OR_EQUAL"),
        }
    }

    fn term(
        self,
        program: &mut Program,
        left: &Field,
        right: &Field,
        position: &Coordinates,
        shared: Option<crate::Location>,
    ) -> Result<Term, Failure> {
        let types = &mut program.table.type_table;
        let a = &types.types[left.column.ty.0 as usize];
        let b = &types.types[right.column.ty.0 as usize];
        if a.kind != b.kind
            || !matches!(
                a.kind,
                TypeKind::Integer { signed: true, .. }
                    | TypeKind::Date {}
                    | TypeKind::Timestamp { .. }
                    | TypeKind::Time { .. }
            )
        {
            return Err(unsupported(
                "join ordering requires compatible integer or temporal columns",
            ));
        }
        let nullable = a.nullable || b.nullable;
        let input = |f: &Field| ProjectInput {
            field: f.index as u32,
            ty: f.column.ty,
        };
        let left = input(left);
        let arguments = vec![
            match shared {
                Some(location) => TableOperand::RepeatedColumn {
                    column: left,
                    location,
                },
                None => TableOperand::Column(left),
            },
            TableOperand::Column(input(right)),
        ];
        Ok(Term {
            value: ProjectValue::Call {
                registry: CALCITE,
                key: self.operator().1,
                arguments,
                ty: insert_type(types, boolean(nullable)),
                position: ObjectPosition::user(position.clone()),
            },
            columns: None,
        })
    }
}

pub(super) fn bind(
    program: &mut Program,
    expression: &Expr,
    fields: &[Field<'_>],
    left_width: usize,
    tokens: &DeclarationTokens<'_>,
    terms: &mut Vec<Term>,
) -> Result<Option<QueryText>, Failure> {
    let is_column = |e: &Expr| {
        matches!(
            without_parentheses(e).0,
            Expr::Identifier(_) | Expr::CompoundIdentifier(_)
        )
    };
    let text = |f: &Field| render_column(f.qualifier, &f.column.name.name);
    let (expr, enclosing) = without_parentheses(expression);
    match expr {
        Expr::BinaryOp { left, op, right } if is_column(left) && is_column(right) => {
            let order = match op {
                BinaryOperator::Lt => Order::Less,
                BinaryOperator::LtEq => Order::LessEqual,
                BinaryOperator::Gt => Order::Greater,
                BinaryOperator::GtEq => Order::GreaterEqual,
                _ => return Ok(None),
            };
            let a = resolve(fields, left, tokens)?;
            let b = resolve(fields, right, tokens)?;
            // The integer binder also handles widening and one-sided pushdown.
            if (a.index < left_width) == (b.index < left_width)
                || matches!(
                    program.table.type_table.types[a.column.ty.0 as usize].kind,
                    TypeKind::Integer { .. }
                )
            {
                return Ok(None);
            }
            let position = tokens.infix_literal_position(left, right, enclosing)?;
            terms.push(order.term(program, a, b, &position, None)?);
            let (ap, ad) = text(a);
            let (bp, bd) = text(b);
            let symbol = order.operator().0;
            Ok(Some(QueryText {
                pretty: format!("{ap} {symbol} {bp}"),
                diagnostic: format!("({ad} {symbol} {bd})"),
            }))
        }
        Expr::Between {
            expr,
            low,
            high,
            negated: false,
            symmetry: None | Some(BetweenSymmetry::Asymmetric),
        } if [expr, low, high].iter().all(|e| is_column(e)) => {
            let a = resolve(fields, expr, tokens)?;
            let lo = resolve(fields, low, tokens)?;
            let hi = resolve(fields, high, tokens)?;
            if [lo, hi]
                .iter()
                .any(|bound| (a.index < left_width) == (bound.index < left_width))
            {
                return Ok(None);
            }
            let position = tokens.infix_literal_position(expr, high, enclosing)?;
            let shared = Some(expr.span().start);
            terms.push(Order::GreaterEqual.term(program, a, lo, &position, shared)?);
            terms.push(Order::LessEqual.term(program, a, hi, &position, shared)?);
            let (ap, ad) = text(a);
            let (lp, ld) = text(lo);
            let (hp, hd) = text(hi);
            Ok(Some(QueryText {
                pretty: format!("{ap} BETWEEN ASYMMETRIC {lp} AND {hp}"),
                diagnostic: format!("({ad} BETWEEN ASYMMETRIC {ld} AND {hd})"),
            }))
        }
        _ => Ok(None),
    }
}
