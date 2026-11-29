//! Bind literal casts to REAL and DOUBLE, including PostgreSQL type aliases.
use super::{
    ConstantFolding, ConstantOperand, graph,
    literal::{Cell, CellText},
    source::{DeclarationTokens, SqlDisplay},
    table::{TypeSpelling, null_cast_type},
    without_parentheses,
};
use crate::{Expr, Failure, unsupported};
use feldera_sql_rel_model::{
    expression_objects::ObjectPosition,
    literals::LiteralValue,
    program::Program,
    types::{FloatFlavor, SqlType, TypeKind},
};
use sqlparser_064::ast::CastKind;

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

    fn bind(
        self,
        program: &mut Program,
        tokens: &DeclarationTokens<'_>,
        batch: ConstantFolding<'_>,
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
        let value = self.literal.float_value(self.flavor);
        if value.is_none() && !matches!(self.literal.value, LiteralValue::Character { .. }) {
            return Err(unsupported("unsupported literal cast to REAL or DOUBLE"));
        }
        // Rex represents a cast of an approximate numeric literal at the
        // requested precision before the relational constant-folding pass.
        let approximate = matches!(self.literal.kind, TypeKind::Float { .. });
        let fold = matches!(batch, ConstantFolding::Enabled(_));
        if value.is_none()
            && !self.literal.needs_non_bmp_wrapper()
            && let ConstantFolding::Enabled(failed) = batch
        {
            failed.set(true);
        }
        let reduced = (fold || nullable || approximate) && value.is_some();
        let root = match value.filter(|_| reduced) {
            Some(value) => graph::append_literal(program, ty, value),
            None => {
                let position = if self.postfix {
                    tokens.postfix_cast_position(self.source, self.enclosing)?
                } else {
                    tokens.cast_position(tokens.literal_span(self.source)?, self.enclosing)?
                };
                let arg = self.literal.emit(program, tokens, self.source)?.0;
                graph::append_calcite_call(
                    program,
                    "SqlStdOperatorTable.CAST",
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

pub(super) fn bind(
    program: &mut Program,
    tokens: &DeclarationTokens<'_>,
    expr: &Expr,
    batch: ConstantFolding<'_>,
) -> Result<Option<ConstantOperand>, Failure> {
    FloatCast::parse(expr)
        .map(|cast| cast.bind(program, tokens, batch))
        .transpose()
}
