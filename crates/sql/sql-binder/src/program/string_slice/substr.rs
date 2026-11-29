//! Calcite's BigQuery SUBSTR convertlet expresses its bounds using searched CASE.
use super::{
    Cell, ConstantOperand, Coordinates, DeclarationTokens, Expr, Failure, display, graph,
    unsupported,
};
use feldera_sql_rel_model::{
    expression_objects::ObjectPosition,
    expressions::ExprId,
    literals::LiteralValue,
    operators::{OperatorObject, StringSlice},
    program::Program,
    source::Origin,
    types::{IntegerWidth, SqlType, TypeKind},
};

struct Convertlet<'a> {
    program: &'a mut Program,
    position: ObjectPosition,
}

impl Convertlet<'_> {
    fn ty(&self, expr: ExprId) -> &SqlType {
        let id = self.program.expressions.expressions[expr.0 as usize].ty;
        &self.program.table.type_table.types[id.0 as usize]
    }

    fn call(&mut self, key: &str, args: Vec<ExprId>, kind: TypeKind, nullable: bool) -> ExprId {
        let ty = graph::insert_type(
            &mut self.program.table.type_table,
            SqlType {
                kind,
                nullable,
                origin: Origin::Absent {},
            },
        );
        graph::append_constant_call(
            self.program,
            OperatorObject::Builtin {
                registry: crate::frel::CALCITE.into(),
                registry_version: "1".into(),
                key: format!("SqlStdOperatorTable.{key}"),
            },
            args,
            ty,
            self.position.clone(),
        )
    }

    fn plus(&mut self, a: ExprId, b: ExprId) -> Result<ExprId, Failure> {
        let (lhs, rhs) = (self.ty(a), self.ty(b));
        let kind = lhs
            .kind
            .arithmetic_result("+", &rhs.kind)
            .ok_or_else(|| unsupported("incompatible SUBSTR index types"))?;
        Ok(self.call(
            "CHECKED_PLUS",
            vec![a, b],
            kind,
            lhs.nullable || rhs.nullable,
        ))
    }

    fn predicate(&mut self, op: &str, left: ExprId, right: ExprId) -> ExprId {
        let nullable = self.ty(left).nullable || self.ty(right).nullable;
        self.call(op, vec![left, right], TypeKind::Boolean {}, nullable)
    }

    fn literal(&mut self, kind: TypeKind, value: Option<i64>) -> ExprId {
        let ty = graph::insert_type(
            &mut self.program.table.type_table,
            SqlType {
                kind,
                nullable: value.is_none(),
                origin: Origin::Absent {},
            },
        );
        match value {
            Some(n) => graph::append_integer(self.program, ty, n),
            None => graph::append_literal(self.program, ty, LiteralValue::Null {}),
        }
    }

    /// Convert the negative BigQuery index to a one-based SQL index.
    fn adjusted_start(
        &mut self,
        value: ExprId,
        start: ExprId,
        one: ExprId,
    ) -> Result<ExprId, Failure> {
        let length_op = match self.ty(value).kind {
            TypeKind::Character { .. } => "CHAR_LENGTH",
            TypeKind::Binary { .. } => "OCTET_LENGTH",
            _ => return Err(unsupported("SUBSTR requires a character or binary operand")),
        };
        let size = self.call(
            length_op,
            vec![value],
            integer_kind(),
            self.ty(value).nullable,
        );
        let after = self.plus(size, one)?;
        self.plus(start, after)
    }
}

fn integer_kind() -> TypeKind {
    TypeKind::Integer {
        signed: true,
        width: IntegerWidth::I32,
    }
}

pub(super) fn start_overflows(size: usize, cell: &Cell) -> bool {
    let Ok(Some(start)) = super::index_value(cell) else {
        return false;
    };
    let width = match cell.kind {
        TypeKind::Integer {
            width: IntegerWidth::I64,
            ..
        } => IntegerWidth::I64,
        _ => IntegerWidth::I32,
    };
    adjusted_index(size, start, width).is_none()
}

pub(super) fn adjusted_index(size: usize, start: i64, width: IntegerWidth) -> Option<i64> {
    let after = i64::try_from(size).ok()?.checked_add(1)?;
    let adjusted = start.checked_add(after)?;
    (width.contains_signed(after) && width.contains_signed(adjusted)).then_some(adjusted)
}

pub(super) fn expand(
    program: &mut Program,
    args: &[&Expr],
    cells: &[Cell],
    tokens: &DeclarationTokens,
    position: Coordinates,
    fold: bool,
) -> Result<ConstantOperand, Failure> {
    let (input, start_cell, length) = match cells {
        [input, start] => (input, start, None),
        [input, start, length] => (input, start, Some(length)),
        _ => {
            return Err(unsupported(
                "SUBSTR expects a value, a start and an optional length",
            ));
        }
    };
    // RexSimplify can choose a CASE arm even when another expression
    // prevents the projection-wide constant executor from reducing calls.
    let simplify = program.context.options.language.optimization_level >= 2;
    let start_value = super::index_value(start_cell)?;
    let start_kind = &start_cell.kind;
    let index_kind = integer_kind()
        .common_numeric_operand(start_kind)
        .cloned()
        .ok_or_else(|| unsupported("SUBSTR requires a typed integer start"))?;
    let value = input.emit(program, tokens, args[0])?.0;
    let mut cx = Convertlet {
        program,
        position: ObjectPosition::user(position),
    };
    // The three-argument form also tests the adjusted start in its outer CASE.
    // Emit that subexpression only when a surviving branch needs it.
    let adjustment = if !simplify || length.is_some() || start_value.is_some_and(|n| n < 0) {
        let start = cx.literal(start_kind.clone(), start_value);
        let one = cx.literal(start_kind.clone(), Some(1));
        let adjusted = cx.adjusted_start(value, start, one)?;
        Some((start, one, adjusted))
    } else {
        None
    };
    let start_index = if simplify {
        match (start_value, adjustment) {
            (Some(n), Some((_, _, adjusted))) if n < 0 => adjusted,
            _ => cx.literal(index_kind, start_value.map(|n| n.max(1))),
        }
    } else {
        let (start, one, adjusted) = adjustment.expect("unreduced SUBSTR has an adjusted index");
        let zero = cx.literal(start_kind.clone(), Some(0));
        let is_zero = cx.predicate("EQUALS", start, zero);
        let is_negative = cx.predicate("LESS_THAN", start, zero);
        cx.call(
            "CASE",
            vec![is_zero, one, is_negative, adjusted, start],
            index_kind,
            cx.ty(adjusted).nullable,
        )
    };
    let mut substring_args = vec![value, start_index];
    if let Some(length) = length {
        let kind = start_kind
            .common_numeric_operand(&length.kind)
            .cloned()
            .or_else(|| matches!(length.kind, TypeKind::Null {}).then(|| start_kind.clone()))
            .ok_or_else(|| unsupported("SUBSTR requires an integer length"))?;
        let n = super::index_value(length)?;
        let count = if fold || simplify && (n.is_none() || length.kind == *start_kind) {
            cx.literal(kind, n.map(|n| n.max(0)))
        } else {
            let length = length.emit(cx.program, tokens, args[2])?.0;
            let zero = cx.literal(start_kind.clone(), Some(0));
            let negative_length = cx.predicate("LESS_THAN", length, zero);
            cx.call(
                "CASE",
                vec![negative_length, zero, length],
                kind,
                cx.ty(length).nullable,
            )
        };
        substring_args.push(count);
    }
    let types: Vec<_> = substring_args.iter().map(|&id| cx.ty(id)).collect();
    let result = StringSlice::Substring
        .result(&types)
        .ok_or_else(|| unsupported("invalid SUBSTR operands"))?;
    let substring = cx.call(
        "SUBSTRING",
        substring_args,
        result.kind.clone(),
        result.nullable,
    );
    let root = if length.is_some() {
        // With three arguments a start strictly before position -LENGTH(value)
        // selects the entire input, even for a NULL or negative length.
        let (_, one, adjusted) = adjustment.expect("three-argument SUBSTR has an adjusted index");
        let before_input = cx.predicate("LESS_THAN", adjusted, one);
        cx.call(
            "CASE",
            vec![before_input, value, substring],
            result.kind,
            result.nullable,
        )
    } else {
        substring
    };
    Ok(ConstantOperand {
        root,
        ty: cx.program.expressions.expressions[root.0 as usize].ty,
        folded: false,
        reduction_changed: false,
        display: display("SUBSTR", cells),
    })
}
