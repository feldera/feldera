//! Projection of the two postfix SQL null predicates.
use super::{
    ConstantOperand, graph,
    graph::{ProjectInput, ProjectValue, TableOperand},
    source::{DeclarationTokens, SqlDisplay},
    without_parentheses,
};
use crate::{Expr, Failure};
use feldera_sql_rel_model::{
    TypeId, TypeTable,
    expression_objects::{ObjectKind, ObjectPosition},
    expressions::ExprId,
    literals::LiteralValue,
    operators::{ARRAY_CONSTRUCTOR_KEY, OperatorObject},
    program::Program,
    source::Origin,
    types::{CharacterMetadata, Precision, SqlType, TypeKind},
};
use sqlparser_064::keywords::Keyword;

#[derive(Clone, Copy)]
pub(super) enum NullTest {
    IsNull,
    IsNotNull,
}

impl NullTest {
    pub(super) fn parse(expr: &Expr) -> Option<(Self, &Expr)> {
        match expr {
            Expr::IsNull(arg) => Some((Self::IsNull, arg)),
            Expr::IsNotNull(arg) => Some((Self::IsNotNull, arg)),
            _ => None,
        }
    }

    pub(super) fn on_column(field: &ProjectValue) -> Option<(Self, ProjectInput, TypeId)> {
        let ProjectValue::Call {
            key, arguments, ty, ..
        } = field
        else {
            return None;
        };
        let [TableOperand::Column(column)] = arguments.as_slice() else {
            return None;
        };
        Some((Self::from_key(key)?, *column, *ty))
    }

    pub(super) fn literal(self, ty: TypeId, is_null: bool) -> ProjectValue {
        ProjectValue::Literal {
            ty,
            value: LiteralValue::Boolean {
                value: self.result(is_null),
            },
        }
    }

    pub(super) fn result(self, is_null: bool) -> bool {
        match self {
            Self::IsNull => is_null,
            Self::IsNotNull => !is_null,
        }
    }

    pub(super) fn key(self) -> &'static str {
        match self {
            Self::IsNull => "SqlStdOperatorTable.IS_NULL",
            Self::IsNotNull => "SqlStdOperatorTable.IS_NOT_NULL",
        }
    }

    pub(super) fn from_key(key: &str) -> Option<Self> {
        match key {
            "SqlStdOperatorTable.IS_NULL" => Some(Self::IsNull),
            "SqlStdOperatorTable.IS_NOT_NULL" => Some(Self::IsNotNull),
            _ => None,
        }
    }

    pub(super) fn suffix(self) -> &'static [Keyword] {
        use Keyword::{IS, NOT, NULL};
        match self {
            Self::IsNull => &[IS, NULL],
            Self::IsNotNull => &[IS, NOT, NULL],
        }
    }

    pub(super) fn display(self, arg: &Expr, pretty: &str, diagnostic: &str) -> SqlDisplay {
        let suffix = match self {
            Self::IsNull => "IS NULL",
            Self::IsNotNull => "IS NOT NULL",
        };
        let pretty = if Self::parse(without_parentheses(arg).0).is_some() {
            format!("({pretty}) {suffix}")
        } else {
            format!("{pretty} {suffix}")
        };
        let mut text = SqlDisplay::atom(pretty);
        text.diagnostic = format!("({diagnostic} {suffix})");
        text
    }

    pub(super) fn bind_constant(
        self,
        program: &mut Program,
        arg: &Expr,
        tokens: &DeclarationTokens,
        enclosing: usize,
        operand: impl FnOnce(&mut Program) -> Result<ConstantOperand, Failure>,
    ) -> Result<ConstantOperand, Failure> {
        // A folded predicate replaces the entire operand subtree in the bound graph.
        let start = program.expressions.expressions.len();
        let operators = program.expressions.operators.len();
        let objects = program.expressions.operator_objects.len();
        let value = operand(program)?;
        if super::literal::is_null_literal(arg) {
            // Calcite infers VARCHAR(1024) for a bare NULL in this predicate.
            let ty = untyped_null_type(&mut program.table.type_table);
            let expr = &mut program.expressions.expressions[value.root.0 as usize];
            if let ObjectKind::Literal { literal } = &mut expr.kind {
                expr.ty = ty;
                literal.ty = ty;
            }
        }
        let display = self.display(arg, &value.display.pretty, &value.display.diagnostic);
        let ty = result_type(&mut program.table.type_table);
        let is_null = known_nullness(program, value.root);
        let simplify = program.context.options.language.optimization_level >= 2;
        let (root, folded) = if let Some(is_null) = is_null.filter(|_| simplify) {
            program.expressions.expressions.truncate(start);
            program.expressions.operators.truncate(operators);
            program.expressions.operator_objects.truncate(objects);
            let result = LiteralValue::Boolean {
                value: self.result(is_null),
            };
            (graph::append_literal(program, ty, result), true)
        } else {
            let position = tokens.postfix_predicate(arg, self.suffix(), enclosing)?;
            (
                graph::append_calcite_call(
                    program,
                    self.key(),
                    vec![value.root],
                    ty,
                    ObjectPosition::user(position),
                ),
                false,
            )
        };
        Ok(ConstantOperand {
            root,
            ty,
            folded,
            reduction_changed: folded || value.reduction_changed,
            display,
        })
    }
}

/// Relational simplification can inspect a literal, input reference, or a
/// null-preserving cast. A computed field can still fail during evaluation,
/// even when its declared type is required.
pub(super) fn known_nullness(program: &Program, root: ExprId) -> Option<bool> {
    let graph = &program.expressions;
    let expression = &graph.expressions[root.0 as usize];
    let types = &program.table.type_table.types;
    match &expression.kind {
        ObjectKind::Literal { literal } => Some(matches!(literal.value, LiteralValue::Null {})),
        ObjectKind::InputRef { .. } => (!types[expression.ty.0 as usize].nullable).then_some(false),
        ObjectKind::Call {
            operator,
            arguments,
        } => {
            let object = graph.operators[operator.0 as usize].object;
            let OperatorObject::Builtin { key, registry, .. } =
                &graph.operator_objects[object.0 as usize]
            else {
                return None;
            };
            if registry != crate::frel::CALCITE {
                return None;
            }
            match key.as_str() {
                ARRAY_CONSTRUCTOR_KEY
                | "SqlStdOperatorTable.IS_NULL"
                | "SqlStdOperatorTable.IS_NOT_NULL" => Some(false),
                "SqlStdOperatorTable.LIKE" | "SqlLibraryOperators.ILIKE" => {
                    (!types[expression.ty.0 as usize].nullable).then_some(false)
                }
                "SqlStdOperatorTable.MOD" => {
                    let [left, right] = arguments.as_slice() else {
                        return None;
                    };
                    let integer = |id: ExprId| match &graph.expressions[id.0 as usize].kind {
                        ObjectKind::Literal { literal }
                            if let LiteralValue::Integer { value } = &literal.value =>
                        {
                            Some(value)
                        }
                        _ => None,
                    };
                    // A literal remainder has a value even when another
                    // projection fails to fold, provided its divisor is nonzero.
                    integer(*left)?;
                    let divisor = integer(*right)?;
                    // A nullable MOD with required literals acquired them
                    // through column substitution. Rex tests the nullability
                    // of those arguments before evaluating the remainder.
                    (divisor != "0" || types[expression.ty.0 as usize].nullable).then_some(false)
                }
                "SqlStdOperatorTable.CAST" => {
                    let [child] = arguments.as_slice() else {
                        return None;
                    };
                    let child = &graph.expressions[child.0 as usize];
                    if let ObjectKind::Literal { literal } = &child.kind
                        && types[child.ty.0 as usize].kind == types[expression.ty.0 as usize].kind
                    {
                        Some(matches!(literal.value, LiteralValue::Null {}))
                    } else {
                        None
                    }
                }
                _ => None,
            }
        }
        _ => None,
    }
}

pub(super) fn result_type(types: &mut TypeTable) -> TypeId {
    graph::insert_type(
        types,
        SqlType {
            kind: TypeKind::Boolean {},
            nullable: false,
            origin: Origin::Absent {},
        },
    )
}

pub(super) fn untyped_null_type(types: &mut TypeTable) -> TypeId {
    graph::insert_type(
        types,
        SqlType {
            kind: TypeKind::Character {
                fixed: false,
                length: Precision::Specified(1024),
                metadata: CharacterMetadata::implicit(),
            },
            nullable: true,
            origin: Origin::Absent {},
        },
    )
}
