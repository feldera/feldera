//! Bind a binary numeric projection while retaining the validated SQL spelling.
use super::{ProjectInput, ProjectValue, ProjectionExpression, TableOperand};
use crate::{
    BinaryOperator, Expr, Failure,
    frel::{CALCITE, arithmetic_key},
    program::{
        ConstantOperand,
        graph::{compose_expression, insert_type},
        literal::Cell,
        source::{DeclarationTokens, SqlDisplay},
        without_parentheses,
    },
    unsupported,
};
use feldera_sql_rel_model::{
    TypeTable,
    expression_objects::ObjectPosition,
    literals::LiteralValue,
    program::Program,
    relation_metadata::Coordinates,
    source::Origin,
    types::{SqlType, TypeKind},
};

use sqlparser_064::{
    ast::{CastKind, Spanned},
    tokenizer::Span,
};

type ResolveColumn<'a> = dyn Fn(&Expr) -> Result<(ProjectInput, String, String), Failure> + 'a;

pub(super) struct Arithmetic<'a, 'sql> {
    pub(super) tokens: &'a DeclarationTokens<'sql>,
    pub(super) reduce_constants: bool,
}

/// MOD and the infix remainder operator have the same Rex overload, but
/// Calcite assigns them different source ranges and SQL spellings.
pub(in crate::program) struct Remainder<'a> {
    operands: [&'a Expr; 2],
    function: Option<Span>,
}

impl<'a> Remainder<'a> {
    pub(in crate::program) fn parse(expr: &'a Expr) -> Option<Self> {
        match expr {
            Expr::BinaryOp {
                left,
                op: BinaryOperator::Modulo,
                right,
            } => Some(Self {
                operands: [left, right],
                function: None,
            }),
            Expr::Function(call) => {
                let (name, args) = crate::scalar_args(call).ok()?;
                let [left, right] = *args.as_slice() else {
                    return None;
                };
                name.eq_ignore_ascii_case("MOD").then_some(Self {
                    operands: [left, right],
                    function: Some(call.name.span()),
                })
            }
            _ => None,
        }
    }

    pub(in crate::program) fn prevents_batch_fold(&self) -> bool {
        let [left, right] = self
            .operands
            .map(|arg| Cell::numeric_operand(without_parentheses(arg).0));
        let (Ok(left), Ok(right)) = (left, right) else {
            return false;
        };
        matches!(right.kind, TypeKind::Null {})
            || matches!(right.value, LiteralValue::Integer { ref value } if value == "0")
                && !matches!(left.value, LiteralValue::Null {})
    }

    pub(in crate::program) fn bind_constant(
        self,
        program: &mut Program,
        tokens: &DeclarationTokens<'_>,
        enclosing: usize,
        fold: bool,
    ) -> Result<ConstantOperand, Failure> {
        let arithmetic = Arithmetic {
            tokens,
            // If MOD fails, Calcite also retains the casts inside its operands.
            reduce_constants: fold && !self.prevents_batch_fold(),
        };
        let types = &mut program.table.type_table;
        let no_columns = |_: &Expr| Err(unsupported("expected a constant remainder operand"));
        let bound = if let Some(span) = self.function {
            arithmetic.modulo(
                types,
                &self.operands,
                no_columns,
                tokens.call_position(span, enclosing)?,
            )?
        } else {
            arithmetic.infix(
                types,
                self.operands,
                &BinaryOperator::Modulo,
                no_columns,
                enclosing,
            )?
        };
        let (value, pretty, diagnostic) = bound.expression;
        let ty = value.ty();
        let folded = matches!(value, ProjectValue::Null(_) | ProjectValue::Integer { .. });
        let root = compose_expression(program, &value, &[]);
        let mut display = SqlDisplay::atom(pretty);
        display.diagnostic = diagnostic;
        Ok(ConstantOperand {
            root,
            ty,
            display,
            folded,
            reduction_changed: bound.reduced,
        })
    }
}

/// Preserve Rex simplification of an integer index even when a sibling
/// prevents executor reduction of the projection.
pub(in crate::program) fn constant_infix(
    program: &mut Program,
    tokens: &DeclarationTokens,
    expr: &Expr,
    fold: bool,
) -> Result<Option<ConstantOperand>, Failure> {
    let (Expr::BinaryOp { left, op, right }, enclosing) = without_parentheses(expr) else {
        return Ok(None);
    };
    if !matches!(
        op,
        BinaryOperator::Plus
            | BinaryOperator::Minus
            | BinaryOperator::Multiply
            | BinaryOperator::Divide
    ) || ![left, right].iter().all(|arg| {
        Cell::numeric_operand(without_parentheses(arg).0)
            .is_ok_and(|cell| matches!(cell.kind, TypeKind::Integer { signed: true, .. }))
    }) {
        return Ok(None);
    }
    let arithmetic = Arithmetic {
        tokens,
        reduce_constants: program.context.options.language.optimization_level >= 2,
    };
    let bound = arithmetic.infix(
        &mut program.table.type_table,
        [left, right],
        op,
        |_| Err(unsupported("expected a constant array index")),
        enclosing,
    )?;
    let (value, pretty, diagnostic) = bound.expression;
    let value = if fold {
        value
    } else {
        bound.before_evaluation.unwrap_or(value)
    };
    let folded = matches!(value, ProjectValue::Integer { .. } | ProjectValue::Null(_));
    let mut display = SqlDisplay::atom(pretty);
    display.diagnostic = diagnostic;
    Ok(Some(ConstantOperand {
        ty: value.ty(),
        root: compose_expression(program, &value, &[]),
        folded,
        reduction_changed: folded,
        display,
    }))
}

impl Arithmetic<'_, '_> {
    pub(super) fn infix(
        &self,
        types: &mut TypeTable,
        operands: [&Expr; 2],
        op: &BinaryOperator,
        column: impl Fn(&Expr) -> Result<(ProjectInput, String, String), Failure>,
        enclosing: usize,
    ) -> Result<ProjectionExpression, Failure> {
        let position = self.infix_position(operands, op, enclosing)?;
        self.bind(types, operands, &op.to_string(), column, position)
    }

    pub(super) fn infix_in_scope(
        &self,
        program: &mut Program,
        operands: [&Expr; 2],
        op: &BinaryOperator,
        references: super::ColumnReferences<'_>,
        enclosing: usize,
    ) -> Result<ProjectionExpression, Failure> {
        let position = self.infix_position(operands, op, enclosing)?;
        self.bind_in_scope(program, operands, &op.to_string(), references, position)
    }

    pub(super) fn bind_in_scope(
        &self,
        program: &mut Program,
        operands: [&Expr; 2],
        symbol: &str,
        references: super::ColumnReferences<'_>,
        position: ObjectPosition,
    ) -> Result<ProjectionExpression, Failure> {
        let mut bind = |arg, preceding| match self.operand(
            &mut program.table.type_table,
            arg,
            &|e| references.bind(e),
            preceding,
        ) {
            Err(e) if e.category == "outside_scope" => {
                let bound = super::bind_operand(program, arg, references, self.tokens)?;
                let (value, q, d) = bound.expression;
                Ok((
                    (value.into(), q, d),
                    bound.before_evaluation,
                    bound.evaluation_failed,
                ))
            }
            result => result.map(|value| (value, None, false)),
        };
        let (left, before_left, failed_left) = bind(operands[0], None)?;
        let (right, before_right, failed_right) =
            bind(operands[1], (symbol != "MOD").then_some(operands[0]))?;
        let types = &mut program.table.type_table;
        let before = if before_left.is_some() || before_right.is_some() {
            let mut lhs = left.clone();
            let mut rhs = right.clone();
            if let Some(original) = before_left {
                lhs.0 = original.into();
            }
            if let Some(original) = before_right {
                rhs.0 = original.into();
            }
            let original = Arithmetic {
                tokens: self.tokens,
                reduce_constants: false,
            };
            Some(
                original
                    .bind_values(types, operands, [lhs, rhs], symbol, position.clone())?
                    .expression
                    .0,
            )
        } else {
            None
        };
        let mut result = self.bind_values(types, operands, [left, right], symbol, position)?;
        if before.is_some() {
            result.reduced = true;
            result.before_evaluation = before;
        }
        result.evaluation_failed |= failed_left || failed_right;
        Ok(result)
    }

    fn infix_position(
        &self,
        operands: [&Expr; 2],
        op: &BinaryOperator,
        enclosing: usize,
    ) -> Result<ObjectPosition, Failure> {
        let [left, right] = operands;
        let tokens = self.tokens;
        Ok(if *op == BinaryOperator::Modulo {
            // Calcite replaces the infix operator with a MOD call at parser
            // position zero, then extends its range to cover the operands.
            let mut range = tokens.arithmetic_position(left, right, 0)?;
            range.line = 0;
            range.column = 0;
            ObjectPosition::Present {
                position: range,
                internal: None,
            }
        } else {
            ObjectPosition::user(tokens.arithmetic_position(left, right, enclosing)?)
        })
    }

    pub(super) fn modulo(
        &self,
        types: &mut TypeTable,
        arguments: &[&Expr],
        column: impl Fn(&Expr) -> Result<(ProjectInput, String, String), Failure>,
        position: Coordinates,
    ) -> Result<ProjectionExpression, Failure> {
        let &[left, right] = arguments else {
            return Err(unsupported("MOD expects two operands"));
        };
        self.bind(
            types,
            [left, right],
            "MOD",
            column,
            ObjectPosition::user(position),
        )
    }

    fn bind(
        &self,
        types: &mut TypeTable,
        [left, right]: [&Expr; 2],
        symbol: &str,
        column: impl Fn(&Expr) -> Result<(ProjectInput, String, String), Failure>,
        position: ObjectPosition,
    ) -> Result<ProjectionExpression, Failure> {
        let lhs = self.operand(types, left, &column, None)?;
        let rhs = self.operand(types, right, &column, (symbol != "MOD").then_some(left))?;
        self.bind_values(types, [left, right], [lhs, rhs], symbol, position)
    }

    fn bind_values(
        &self,
        types: &mut TypeTable,
        [left, right]: [&Expr; 2],
        [
            (mut lhs, mut left_pretty, mut left_diagnostic),
            (mut rhs, mut right_pretty, mut right_diagnostic),
        ]: [(TableOperand, String, String); 2],
        symbol: &str,
        position: ObjectPosition,
    ) -> Result<ProjectionExpression, Failure> {
        // For ordinary infix arithmetic Rex infers a bare NULL on the right
        // from the left operand. MOD has an independent divisor type.
        if !self.reduce_constants
            && !matches!(symbol, "MOD" | "%")
            && matches!(rhs, TableOperand::Null(ty) if matches!(types.types[ty.0 as usize].kind, TypeKind::Null {}))
        {
            let left_type = &types.types[lhs.ty().0 as usize];
            rhs = TableOperand::Null(insert_type(
                types,
                SqlType {
                    nullable: true,
                    ..left_type.clone()
                },
            ));
        }
        // Calcite validates a NULL-typed input column as DECIMAL before
        // applying numeric operators. A bare NULL literal is contextual instead.
        let mut null_column = false;
        for (operand, expr, pretty, diagnostic) in [
            (&mut lhs, left, &mut left_pretty, &mut left_diagnostic),
            (&mut rhs, right, &mut right_pretty, &mut right_diagnostic),
        ] {
            if matches!(operand, TableOperand::Column(c) if matches!(types.types[c.ty.0 as usize].kind, TypeKind::Null {}))
                && !matches!(symbol, "MOD" | "%")
            {
                let ty = insert_type(
                    types,
                    SqlType {
                        kind: TypeKind::DEFAULT_NUMERIC,
                        nullable: true,
                        origin: Origin::Absent {},
                    },
                );
                *operand = ProjectValue::Call {
                    registry: CALCITE,
                    key: "SqlStdOperatorTable.CAST",
                    arguments: vec![operand.clone()],
                    ty,
                    position: ObjectPosition::Present {
                        position: self.tokens.coordinates(expr.span())?,
                        internal: None,
                    },
                }
                .into();
                *pretty = format!("CAST({pretty} AS DECIMAL(38, 19))");
                *diagnostic = format!("CAST({diagnostic} AS DECIMAL(38, 19))");
                null_column = true;
            }
        }
        let left_type = &types.types[lhs.ty().0 as usize];
        let right_type = &types.types[rhs.ty().0 as usize];
        let numeric = |ty: &TypeKind| {
            matches!(
                ty,
                TypeKind::Integer { signed: true, .. }
                    | TypeKind::Decimal { .. }
                    | TypeKind::Float { .. }
            )
        };
        let interval_and_number =
            |a: &TypeKind, b: &TypeKind| matches!(a, TypeKind::Interval { .. }) && numeric(b);
        let temporal = match symbol {
            "+" => left_type
                .kind
                .datetime_interval_result(&right_type.kind)
                .map(|kind| ("SqlStdOperatorTable.DATETIME_PLUS", kind, false))
                .or_else(|| {
                    right_type
                        .kind
                        .datetime_interval_result(&left_type.kind)
                        .map(|kind| ("SqlStdOperatorTable.DATETIME_PLUS", kind, true))
                }),
            "-" => left_type
                .kind
                .datetime_interval_result(&right_type.kind)
                .map(|kind| ("SqlStdOperatorTable.MINUS_DATE", kind, false)),
            "/" if interval_and_number(&left_type.kind, &right_type.kind) => Some((
                "SqlStdOperatorTable.CHECKED_DIVIDE",
                left_type.kind.clone(),
                false,
            )),
            "*" if interval_and_number(&left_type.kind, &right_type.kind) => Some((
                "SqlStdOperatorTable.CHECKED_MULTIPLY",
                left_type.kind.clone(),
                false,
            )),
            "*" if interval_and_number(&right_type.kind, &left_type.kind) => Some((
                "SqlStdOperatorTable.CHECKED_MULTIPLY",
                right_type.kind.clone(),
                false,
            )),
            _ => None,
        };
        let (key, kind, reverse) = if let Some(temporal) = temporal {
            temporal
        } else {
            let kind = match (&left_type.kind, &right_type.kind) {
                (left, right) if matches!(symbol, "MOD" | "%") => {
                    left.arithmetic_result("MOD", right)
                }
                (TypeKind::Null {}, ty) | (ty, TypeKind::Null {}) => {
                    ty.common_numeric_operand(ty).cloned()
                }
                (left, right) => left.arithmetic_result(symbol, right),
            }
            .ok_or_else(|| unsupported("arithmetic operands require compatible numeric types"))?;
            let key = arithmetic_key(symbol, matches!(kind, TypeKind::Integer { .. }))?;
            (key, kind, false)
        };
        let decimal = matches!(kind, TypeKind::Decimal { .. });
        let result = SqlType {
            kind,
            nullable: left_type.nullable || right_type.nullable,
            origin: Origin::Absent {},
        };
        let ty = insert_type(types, result);
        let mut value = ProjectValue::Call {
            registry: CALCITE,
            key,
            arguments: if reverse {
                vec![rhs, lhs]
            } else {
                vec![lhs, rhs]
            },
            ty,
            position: position.clone(),
        };
        if decimal {
            value = value.annotate_decimal(position);
        }
        if null_column && self.reduce_constants {
            value = ProjectValue::Null(ty);
        }
        let mut changes = if self.reduce_constants {
            super::constants::reduce(types, [&mut value], |_| None, true)
        } else {
            Default::default()
        };
        // SQL's arithmetic operators associate to the left. Preserve the
        // validated tree when a nested operand needs parentheses.
        let precedence = |op: &str| match op {
            "+" | "-" => 1,
            "*" | "/" | "%" => 2,
            _ => 3,
        };
        for (expr, pretty, diagnostic, right_operand) in [
            (left, &mut left_pretty, &mut left_diagnostic, false),
            (right, &mut right_pretty, &mut right_diagnostic, true),
        ] {
            match without_parentheses(expr).0 {
                Expr::BinaryOp { op, .. } if symbol != "MOD" => {
                    let child = precedence(&op.to_string());
                    if child < precedence(symbol) || right_operand && child == precedence(symbol) {
                        *pretty = format!("({pretty})");
                    }
                }
                Expr::Function(_)
                    if diagnostic.starts_with("(MOD(") && diagnostic.ends_with(')') =>
                {
                    *diagnostic = diagnostic[1..diagnostic.len() - 1].to_owned();
                }
                _ => {}
            }
        }
        let (pretty, diagnostic) = if symbol == "MOD" {
            (
                format!("MOD({left_pretty}, {right_pretty})"),
                format!("(MOD({left_diagnostic}, {right_diagnostic}))"),
            )
        } else {
            (
                format!("{left_pretty} {symbol} {right_pretty}"),
                format!("({left_diagnostic} {symbol} {right_diagnostic})"),
            )
        };
        Ok(ProjectionExpression {
            reduced: null_column && self.reduce_constants || !changes.reduced.is_empty(),
            evaluation_failed: changes.failed,
            before_evaluation: changes.before_evaluation.pop().map(|(_, value)| value),
            expression: (value, pretty, diagnostic),
        })
    }

    fn operand(
        &self,
        types: &mut TypeTable,
        expr: &Expr,
        column: &ResolveColumn<'_>,
        preceding: Option<&Expr>,
    ) -> Result<(TableOperand, String, String), Failure> {
        let (inner, enclosing) = crate::program::without_parentheses(expr);
        if matches!(inner, Expr::Identifier(_) | Expr::CompoundIdentifier(_)) {
            let (input, pretty, diagnostic) = column(inner)?;
            return Ok((TableOperand::Column(input), pretty, diagnostic));
        }
        let nested = match inner {
            Expr::BinaryOp { left, op, right } => {
                Some(self.infix(types, [left, right], op, column, enclosing)?)
            }
            expr if let Some(Remainder {
                operands,
                function: Some(span),
            }) = Remainder::parse(expr) =>
            {
                Some(self.modulo(
                    types,
                    &operands,
                    column,
                    self.tokens.call_position(span, enclosing)?,
                )?)
            }
            _ => None,
        };
        if let Some(nested) = nested {
            let (value, sql, diagnostic) = nested.expression;
            return Ok((value.into(), sql, diagnostic));
        }
        if let Expr::Cast {
            kind: CastKind::Cast,
            expr: child,
            data_type,
            format: None,
        } = inner
            && matches!(
                without_parentheses(child).0,
                Expr::BinaryOp { .. }
                    | Expr::Function(_)
                    | Expr::Identifier(_)
                    | Expr::CompoundIdentifier(_)
            )
        {
            let (arg, pretty, diagnostic) = self.operand(types, child, column, None)?;
            let (kind, spelling) = super::null_cast_type(data_type)?;
            let source = &types.types[arg.ty().0 as usize];
            if !matches!(
                (&source.kind, &kind),
                (
                    TypeKind::Integer { signed: true, .. },
                    TypeKind::Integer { signed: true, .. }
                )
            ) {
                return Err(unsupported(
                    "expected a cast between signed integer arithmetic operands",
                ));
            }
            let value = if source.kind == kind {
                arg
            } else {
                let nullable = source.nullable;
                let ty = insert_type(
                    types,
                    SqlType {
                        nullable,
                        origin: Origin::Absent {},
                        kind,
                    },
                );
                ProjectValue::Call {
                    registry: CALCITE,
                    key: "SqlStdOperatorTable.CAST",
                    arguments: vec![arg],
                    ty,
                    position: ObjectPosition::user(
                        self.tokens
                            .cast_position(self.tokens.literal_span(child)?, enclosing)?,
                    ),
                }
                .into()
            };
            return Ok((
                value,
                spelling.cast(&pretty, true, false),
                spelling.cast(&diagnostic, false, false),
            ));
        }
        if !self.reduce_constants
            && let Some(value) = self.text_cast(types, inner, enclosing, preceding)?
        {
            return Ok(value);
        }
        let cell = Cell::numeric_operand(inner)?;
        if !matches!(
            cell.value,
            LiteralValue::Integer { .. } | LiteralValue::Null {} | LiteralValue::Decimal { .. }
        ) {
            return Err(unsupported("expected an exact numeric arithmetic literal"));
        }
        let (value, pretty, diagnostic) = cell.into_projection(types, self.tokens, expr)?;
        Ok((value.into(), pretty, diagnostic))
    }

    /// Without relational folding, a cast of character text stays in Rex.
    /// Numeric literals can still take their target width during conversion.
    pub(super) fn text_cast(
        &self,
        types: &mut TypeTable,
        expr: &Expr,
        enclosing: usize,
        preceding: Option<&Expr>,
    ) -> Result<Option<(TableOperand, String, String)>, Failure> {
        let Expr::Cast {
            kind: kind @ (CastKind::Cast | CastKind::DoubleColon),
            expr: child,
            data_type,
            format: None,
        } = expr
        else {
            return Ok(None);
        };
        let cell = Cell::parse(child)?;
        if !matches!(cell.kind, TypeKind::Character { .. }) {
            return Ok(None);
        }
        let (target, spelling) = super::null_cast_type(data_type)?;
        if !matches!(target, TypeKind::Integer { signed: true, .. }) {
            return Err(unsupported("expected a signed integer literal cast"));
        }
        let postfix = *kind == CastKind::DoubleColon;
        let position = if postfix
            && enclosing == 0
            && let Some(left) = preceding
        {
            self.tokens.arithmetic_position(left, expr, 0)?
        } else if postfix {
            self.tokens.postfix_cast_position(child, enclosing)?
        } else {
            self.tokens.cast_position(child.span(), enclosing)?
        };
        let (input, pretty, diagnostic) = cell.into_projection(types, self.tokens, child)?;
        let value = ProjectValue::Call {
            registry: CALCITE,
            key: "SqlStdOperatorTable.CAST",
            arguments: vec![input.into()],
            ty: insert_type(
                types,
                SqlType {
                    kind: target,
                    nullable: false,
                    origin: Origin::Absent {},
                },
            ),
            position: ObjectPosition::user(position),
        };
        Ok(Some((
            value.into(),
            spelling.cast(&pretty, true, postfix),
            spelling.cast(&diagnostic, false, postfix),
        )))
    }
}
