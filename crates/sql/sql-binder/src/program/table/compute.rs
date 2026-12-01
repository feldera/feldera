//! Bind scalar projections over a table row.

use super::{ColumnReferences, ProjectValue, Projection, ProjectionExpression, TableOperand};
use crate::{
    Expr, Failure, Spanned,
    frel::CALCITE,
    program::{extract, graph::insert_type, literal::Cell, source::DeclarationTokens},
    scalar_args, unsupported,
};
use feldera_sql_rel_model::{
    expression_objects::ObjectPosition,
    operators::{
        ArrayReduction, ArrayTransform, CollectionLength, FloatPredicate, SIGN_KEY, Truncation,
        TruthTest,
    },
    program::Program,
    source::Origin,
    types::{FloatFlavor, SqlType, TypeKind},
};
use sqlparser_064::ast::{CastKind, Ident};

pub(super) fn projection(
    program: &mut Program,
    expression: &Expr,
    alias: Option<&Ident>,
    references: ColumnReferences,
    tokens: &DeclarationTokens<'_>,
    ordinal: usize,
) -> Result<Projection, Failure> {
    let (inner, enclosing) = crate::program::without_parentheses(expression);
    let column = |expr: &Expr| references.bind(expr);
    let fold = program.context.options.language.optimization_level >= 2;
    let arithmetic = super::arithmetic::Arithmetic {
        tokens,
        reduce_constants: fold,
    };
    let types = &mut program.table.type_table;
    let mut reduced = false;
    let mut evaluation_failed = false;
    let mut before_evaluation = None;
    let (value, pretty, diagnostic) = match inner {
        Expr::Case {
            operand: None,
            conditions,
            else_result,
            ..
        } => {
            let position =
                tokens.coordinates(tokens.parenthesized_span(inner.span(), enclosing)?)?;
            return super::searched_case::bind(
                program,
                references,
                tokens,
                conditions,
                else_result.as_deref(),
                position,
            )
            .map(|projection| projection.into_field(ordinal, alias));
        }
        expr if let Some((array, index)) = crate::program::array::subscript(expr) => {
            let bound = super::array_item::projection(
                program,
                (array, index),
                references,
                tokens,
                ordinal,
                ObjectPosition::user(tokens.coordinates(tokens.literal_span(expression)?)?),
            )?;
            reduced = bound.reduced;
            evaluation_failed = bound.evaluation_failed;
            before_evaluation = bound.before_evaluation;
            bound.expression
        }
        Expr::UnaryOp {
            op: sqlparser_064::ast::UnaryOperator::Not,
            expr,
        } => {
            // RexSimplify cancels a pair of NOTs before simplifying the
            // comparison inside them, retaining that comparison's source range.
            let double_negation = match crate::program::without_parentheses(expr).0 {
                Expr::UnaryOp {
                    op: sqlparser_064::ast::UnaryOperator::Not,
                    expr,
                } if fold => Some(expr.as_ref()),
                _ => None,
            };
            let argument = double_negation.unwrap_or(expr);
            let (input, pretty, diagnostic) =
                super::bind_operand(program, argument, references, tokens)?.expression;
            let ty = input.ty();
            if !matches!(
                program.table.type_table.types[ty.0 as usize].kind,
                TypeKind::Boolean {}
            ) {
                return Err(unsupported("NOT requires a Boolean operand"));
            }
            if double_negation.is_some() {
                (
                    input,
                    format!("NOT NOT {pretty}"),
                    format!("(NOT (NOT {diagnostic}))"),
                )
            } else {
                let position =
                    ObjectPosition::user(tokens.coordinates(tokens.literal_span(expression)?)?);
                (
                    super::filter::comparison::negate(input, position, fold),
                    format!("NOT {pretty}"),
                    format!("(NOT {diagnostic})"),
                )
            }
        }
        Expr::UnaryOp {
            op: sqlparser_064::ast::UnaryOperator::Minus,
            expr,
        } if !matches!(crate::program::without_parentheses(expr).0, Expr::Value(_)) => {
            if super::closed::is_closed(expr)
                && let Some(bound) = super::closed::try_projection(program, expression, tokens)?
            {
                return Ok(bound.into_field(ordinal, alias));
            }
            let (input, pretty, diagnostic) =
                super::bind_operand(program, expr, references, tokens)?.expression;
            let ty = input.ty();
            let key = match program.table.type_table.types[ty.0 as usize].kind {
                TypeKind::Integer { signed: true, .. } => "SqlStdOperatorTable.CHECKED_UNARY_MINUS",
                TypeKind::Decimal { .. } | TypeKind::Float { .. } => {
                    "SqlStdOperatorTable.UNARY_MINUS"
                }
                _ => return Err(unsupported("unary minus requires a numeric operand")),
            };
            let position =
                ObjectPosition::user(tokens.coordinates(tokens.literal_span(expression)?)?);
            let call = ProjectValue::Call {
                registry: CALCITE,
                key,
                arguments: vec![input.into()],
                ty,
                position: position.clone(),
            };
            let value = if matches!(
                program.table.type_table.types[ty.0 as usize].kind,
                TypeKind::Decimal { .. }
            ) {
                call.annotate_decimal(position)
            } else {
                call
            };
            (value, format!("- {pretty}"), format!("(- {diagnostic})"))
        }
        Expr::Value(_) | Expr::UnaryOp { .. } | Expr::TypedString(_) => {
            let cell = Cell::parse(expression)?;
            cell.into_projection(types, tokens, expression)?
        }
        Expr::Cast {
            kind: CastKind::Cast,
            expr,
            data_type: target @ crate::DataType::Array(_),
            format: None,
        } if matches!(crate::program::without_parentheses(expr).0, Expr::Array(_))
            || !super::closed::is_closed(expr) =>
        {
            super::array_constructor::cast(program, expr, target, references, tokens, enclosing)?
        }
        Expr::Cast {
            kind: kind @ (CastKind::Cast | CastKind::DoubleColon | CastKind::SafeCast),
            expr,
            data_type,
            format: None,
        } => {
            if super::closed::is_closed(expr)
                && let Some(bound) = super::closed::try_projection(program, expression, tokens)?
            {
                return Ok(bound.into_field(ordinal, alias));
            }
            let (input, pretty, diagnostic) =
                if !matches!(
                    crate::program::without_parentheses(expr).0,
                    Expr::CompoundIdentifier(_) | Expr::Identifier(_)
                ) || crate::program::variant_cast::operand_of_cast(expr).is_some()
                {
                    let field =
                        super::bind_field(program, expr, None, references, tokens, ordinal)?;
                    (field.value, field.pretty, field.diagnostic)
                } else {
                    let (field, pretty, diagnostic) =
                        column(crate::program::without_parentheses(expr).0)?;
                    (ProjectValue::Column(field), pretty, diagnostic)
                };
            let types = &mut program.table.type_table;
            let (target, spelling) = super::null_cast_type(data_type)?;
            let source = &types.types[input.ty().0 as usize];
            if !source.kind.supports_column_cast_to(&target) {
                return Err(unsupported("unsupported column cast"));
            }
            let safe = *kind == CastKind::SafeCast;
            let postfix = *kind == CastKind::DoubleColon;
            let decimal = matches!(target, TypeKind::Decimal { .. });
            let same_kind = source.kind == target;
            let nullable = source.cast_result_nullable(&target, safe);
            let value = if fold && same_kind && (!safe || (nullable == source.nullable && !decimal))
            {
                input
            } else {
                if safe && !nullable {
                    let position = tokens.cast_position(tokens.literal_span(expr)?, enclosing)?;
                    return Err(tokens.compilation_error(
                        position,
                        crate::program::variant_cast::REQUIRED_VARIANT.into(),
                    ));
                }
                let annotate = decimal && (!fold || safe || !source.kind.fits_decimal(&target));
                let ty = insert_type(
                    types,
                    SqlType {
                        kind: target,
                        nullable,
                        origin: Origin::Absent {},
                    },
                );
                // SAFE_CAST to the same scalar type only widens nullability.
                // Calcite retains both calls for a DECIMAL precision annotation.
                let widen_only = fold && safe && same_kind && !decimal;
                let position = if widen_only {
                    ObjectPosition::Absent {}
                } else if postfix {
                    ObjectPosition::user(tokens.postfix_cast_position(expr, enclosing)?)
                } else {
                    ObjectPosition::user(
                        tokens.cast_position(tokens.literal_span(expr)?, enclosing)?,
                    )
                };
                let cast = ProjectValue::Call {
                    registry: CALCITE,
                    key: if safe && !widen_only {
                        "SqlLibraryOperators.SAFE_CAST"
                    } else {
                        "SqlStdOperatorTable.CAST"
                    },
                    arguments: vec![input.into()],
                    ty,
                    position: position.clone(),
                };
                if annotate {
                    cast.annotate_decimal(position)
                } else {
                    cast
                }
            };
            let sql = |column: &str, quoted| {
                if safe {
                    spelling.safe_cast(column, quoted)
                } else {
                    spelling.cast(column, quoted, postfix)
                }
            };
            (value, sql(&pretty, true), sql(&diagnostic, false))
        }
        expr if let Some((test, arg)) = crate::program::null_test::NullTest::parse(expr) => {
            use feldera_sql_rel_model::literals::LiteralValue;
            let mut field = super::bind_field(program, arg, None, references, tokens, ordinal)?;
            let position =
                ObjectPosition::user(tokens.postfix_predicate(arg, test.suffix(), enclosing)?);
            let types = &mut program.table.type_table;
            let ty = crate::program::null_test::result_type(types);
            if crate::program::literal::is_null_literal(arg) {
                field.value =
                    ProjectValue::Null(crate::program::null_test::untyped_null_type(types));
            }
            let known = match &field.value {
                ProjectValue::Null(_) => Some(true),
                ProjectValue::Literal { value, .. } => Some(matches!(value, LiteralValue::Null {})),
                ProjectValue::Integer { .. } => Some(false),
                ProjectValue::Column(input) if !types.types[input.ty.0 as usize].nullable => {
                    Some(false)
                }
                ProjectValue::Call {
                    key: "SqlStdOperatorTable.IS_NULL" | "SqlStdOperatorTable.IS_NOT_NULL",
                    ..
                } => Some(false),
                _ => None,
            };
            let predicate = |value: ProjectValue| ProjectValue::Call {
                registry: CALCITE,
                key: test.key(),
                arguments: vec![value.into()],
                ty,
                position: position.clone(),
            };
            let text = test.display(arg, &field.pretty, &field.diagnostic);
            evaluation_failed = field.evaluation_failed;
            reduced = field.reduced;
            before_evaluation = field.before_evaluation.map(predicate);
            let value = if let Some(is_null) = known.filter(|_| fold) {
                reduced = true;
                before_evaluation.get_or_insert_with(|| predicate(field.value));
                test.literal(ty, is_null)
            } else {
                predicate(field.value)
            };
            (value, text.pretty, text.diagnostic)
        }
        Expr::Extract { field, expr, .. } => {
            if super::closed::is_closed(expr)
                && let Some(bound) = super::closed::try_projection(program, expression, tokens)?
            {
                return Ok(bound.into_field(ordinal, alias));
            }
            let (input, pretty, diagnostic) =
                super::bind_operand(program, expr, references, tokens)?.expression;
            let types = &mut program.table.type_table;
            let field = extract::field_name(field)?;
            let operand = types.types[input.ty().0 as usize].clone();
            let ty = extract::result_type(types, &field, &operand.kind, operand.nullable)?;
            let keyword =
                tokens.prefix_keyword(expr.span(), &[sqlparser_064::keywords::Keyword::EXTRACT])?;
            let display = |column| format!("EXTRACT({field} FROM {column})");
            let (pretty, diagnostic) = (display(pretty), display(diagnostic));
            let flag = TableOperand::time_unit(types, field);
            (
                ProjectValue::Call {
                    registry: CALCITE,
                    key: "SqlStdOperatorTable.EXTRACT",
                    arguments: vec![flag, input.into()],
                    ty,
                    position: ObjectPosition::user(tokens.call_position(keyword, enclosing)?),
                },
                pretty,
                diagnostic,
            )
        }
        Expr::IsTrue(expr)
        | Expr::IsFalse(expr)
        | Expr::IsNotTrue(expr)
        | Expr::IsNotFalse(expr) => {
            use sqlparser_064::keywords::Keyword::{FALSE, IS, NOT, TRUE};
            let (test, suffix, negate): (_, &[_], _) = match inner {
                Expr::IsTrue(_) => (TruthTest::IS_TRUE, &[IS, TRUE], false),
                Expr::IsFalse(_) => (TruthTest::IS_FALSE, &[IS, FALSE], true),
                Expr::IsNotTrue(_) => (TruthTest::IS_NOT_TRUE, &[IS, NOT, TRUE], true),
                _ => (TruthTest::IS_NOT_FALSE, &[IS, NOT, FALSE], false),
            };
            let (input, pretty, diagnostic) = column(crate::program::without_parentheses(expr).0)?;
            let ty = &types.types[input.ty.0 as usize];
            if !matches!(ty.kind, TypeKind::Boolean {}) {
                return Err(unsupported("truth tests require a BOOLEAN operand"));
            }
            let simplified = fold && !ty.nullable;
            let value = if simplified && !negate {
                ProjectValue::Column(input)
            } else {
                let (key, position) = if simplified {
                    ("SqlStdOperatorTable.NOT", ObjectPosition::Absent {})
                } else {
                    (
                        test.key,
                        ObjectPosition::user(tokens.postfix_predicate(expr, suffix, enclosing)?),
                    )
                };
                ProjectValue::Call {
                    registry: CALCITE,
                    key,
                    arguments: vec![TableOperand::Column(input)],
                    ty: insert_type(types, super::filter::boolean(false)),
                    position,
                }
            };
            (
                value,
                format!("{pretty} {}", test.sql),
                format!("({diagnostic} {})", test.sql),
            )
        }
        expr if let Some(pattern) = crate::program::pattern::PatternSyntax::parse(expr) => {
            let (value, text) = pattern.over_table(
                types,
                tokens,
                enclosing,
                fold,
                crate::program::pattern::PatternUse::Projection,
                column,
            )?;
            (value, text.pretty, text.diagnostic)
        }
        expr if let Some((bounds, op)) = super::filter::integer_bounds(expr) => {
            let spelling = if references.written_only {
                super::filter::QuerySpelling::Parsed
            } else {
                super::filter::QuerySpelling::Validated
            };
            let checkpoint = crate::program::graph::BindingCheckpoint::new(program);
            let bounds = super::filter::bind_integer_bounds(
                &mut program.table.type_table,
                bounds,
                op,
                enclosing,
                spelling,
                &arithmetic,
                &column,
            );
            let (value, text) = match bounds {
                Err(e) if e.category == "outside_scope" => {
                    checkpoint.discard(program);
                    super::logic::Logic {
                        references,
                        tokens,
                        reduce: fold,
                    }
                    .bind(program, expression)?
                }
                result => result?,
            };
            (value, text.pretty, text.diagnostic)
        }
        Expr::BinaryOp {
            op: sqlparser_064::ast::BinaryOperator::And | sqlparser_064::ast::BinaryOperator::Or,
            ..
        } => {
            let (value, text) = super::logic::Logic {
                references,
                tokens,
                reduce: fold,
            }
            .bind(program, expression)?;
            (value, text.pretty, text.diagnostic)
        }
        expr if let Some(comparison) = super::filter::comparison::Comparison::parse(expr) => {
            comparison
                .bind_in_scope(
                    program,
                    references,
                    &arithmetic,
                    enclosing,
                    super::filter::comparison::Context::Scalar,
                )?
                .into_scalar(&mut program.table.type_table)
        }
        Expr::BinaryOp {
            left,
            op: crate::BinaryOperator::StringConcat,
            right,
        } => {
            let bound = crate::program::runtime_call::over_columns(
                crate::program::runtime_call::ColumnFunction::Concat(
                    feldera_sql_rel_model::operators::Concatenation::Infix,
                ),
                program,
                &[left, right],
                references,
                tokens.arithmetic_position(left, right, enclosing)?,
                tokens,
            )?;
            return Ok(bound.into_field(ordinal, alias));
        }
        Expr::BinaryOp { left, op, right } => {
            let bound =
                arithmetic.infix_in_scope(program, [left, right], op, references, enclosing)?;
            evaluation_failed = bound.evaluation_failed;
            reduced = bound.reduced;
            before_evaluation = bound.before_evaluation;
            bound.expression
        }
        expression
            if let Some(slice) = crate::program::string_slice::SliceSyntax::parse(expression) =>
        {
            slice.over_table(program, references, tokens, enclosing, fold)?
        }
        Expr::Floor { expr, field } | Expr::Ceil { expr, field }
            if matches!(
                field,
                crate::CeilFloorKind::DateTimeField(crate::DateTimeField::NoDateTime)
            ) && !super::closed::is_closed(expr) =>
        {
            let name = if matches!(inner, Expr::Floor { .. }) {
                "FLOOR"
            } else {
                "CEIL"
            };
            return super::scalar_call::bind(
                program,
                name,
                &[expr],
                references,
                tokens,
                tokens.coordinates(tokens.literal_span(expression)?)?,
            )
            .map(|bound| bound.into_field(ordinal, alias));
        }
        Expr::Function(function) => {
            let (name, arguments) = scalar_args(function)?;
            let name = name.to_ascii_uppercase();
            if name == "NULLIF" {
                super::coalesce::null_if(
                    program,
                    &arguments,
                    references,
                    tokens,
                    tokens.call_position(function.name.span(), enclosing)?,
                )?
            } else if name == "ARRAY_FILTER" {
                super::array_filter::bind(
                    program,
                    &arguments,
                    references,
                    tokens,
                    tokens.call_position(function.name.span(), enclosing)?,
                )?
            } else if name == "COALESCE" {
                super::coalesce::bind(
                    program,
                    &arguments,
                    references,
                    tokens,
                    tokens.call_position(function.name.span(), enclosing)?,
                )?
            } else if feldera_sql_rel_model::operators::ArrayCombination::named(&name).is_some()
                || matches!(
                    name.as_str(),
                    "CHAR_LENGTH"
                        | "ROUND"
                        | "TRUNCATE"
                        | "TRUNC"
                        | "REPEAT"
                        | "GREATEST"
                        | "LEAST"
                )
            {
                if feldera_sql_rel_model::operators::ArrayCombination::named(&name).is_none()
                    && arguments.iter().all(|expr| super::closed::is_closed(expr))
                    && let Some(bound) = super::closed::try_projection(program, expression, tokens)?
                {
                    return Ok(bound.into_field(ordinal, alias));
                }
                return super::scalar_call::bind(
                    program,
                    &name,
                    &arguments,
                    references,
                    tokens,
                    tokens.call_position(function.name.span(), enclosing)?,
                )
                .map(|bound| bound.into_field(ordinal, alias));
            } else if name == "NOW" && arguments.is_empty() {
                let ty = insert_type(
                    types,
                    SqlType {
                        kind: TypeKind::Timestamp {
                            precision: feldera_sql_rel_model::types::Precision::Specified(6),
                            zone: feldera_sql_rel_model::types::TimeZone::None,
                        },
                        origin: Origin::Absent {},
                        nullable: false,
                    },
                );
                (
                    ProjectValue::Call {
                        registry: crate::frel::FELDERA,
                        key: feldera_sql_rel_model::operators::NOW_KEY,
                        ty,
                        arguments: vec![],
                        position: ObjectPosition::user(
                            tokens.call_position(function.name.span(), enclosing)?,
                        ),
                    },
                    "NOW()".into(),
                    "NOW()".into(),
                )
            } else if name == "TIMESTAMPDIFF"
                && arguments
                    .iter()
                    .skip(1)
                    .any(|arg| !super::closed::is_closed(arg))
            {
                crate::program::timestamp_diff::over_table(
                    program,
                    tokens,
                    &arguments,
                    references,
                    tokens.call_position(function.name.span(), enclosing)?,
                )?
            } else if name == "TIMESTAMPADD" {
                super::timestamp_add::bind(
                    program,
                    &arguments,
                    references,
                    tokens,
                    tokens.call_position(function.name.span(), enclosing)?,
                )?
            } else if name == "MOD" {
                let &[left, right] = arguments.as_slice() else {
                    return Err(unsupported("MOD expects two operands"));
                };
                let bound = arithmetic.bind_in_scope(
                    program,
                    [left, right],
                    "MOD",
                    references,
                    ObjectPosition::user(tokens.call_position(function.name.span(), enclosing)?),
                )?;
                evaluation_failed = bound.evaluation_failed;
                reduced = bound.reduced;
                before_evaluation = bound.before_evaluation;
                bound.expression
            } else if name == "SPLIT" {
                crate::program::split::column_call(
                    types,
                    &arguments,
                    column,
                    tokens,
                    tokens.call_position(function.name.span(), enclosing)?,
                )?
            } else if let Some(runtime) = crate::program::runtime_call::ColumnFunction::named(&name)
            {
                if fold
                    && (name == "CONCAT"
                        || matches!(runtime, crate::program::runtime_call::ColumnFunction::Text(f) if f.format_input().is_none()))
                    && arguments.iter().all(|arg| Cell::parse(arg).is_ok())
                {
                    return super::closed::projection(
                        program,
                        expression,
                        tokens,
                        crate::program::array::Context::Projection,
                    )
                    .map(|p| p.into_field(ordinal, alias));
                }
                if name == "SEQUENCE" {
                    references.check_argument_names(&arguments, tokens)?;
                }
                let bound = crate::program::runtime_call::over_columns(
                    runtime,
                    program,
                    &arguments,
                    references,
                    tokens.call_position(function.name.span(), enclosing)?,
                    tokens,
                )?;
                reduced = bound.reduced;
                before_evaluation = bound.before_evaluation;
                evaluation_failed = bound.evaluation_failed;
                bound.expression
            } else if name == "MAP_CONTAINS_KEY" {
                let pos = tokens.call_position(function.name.span(), enclosing)?;
                references.check_argument_names(&arguments, tokens)?;
                let args = crate::program::map_lookup::arguments(&arguments, tokens, &pos)?;
                let bound = super::map_lookup::projection(
                    program, expression, args, references, tokens, pos, ordinal,
                )?;
                reduced = bound.reduced;
                before_evaluation = bound.before_evaluation;
                evaluation_failed = bound.evaluation_failed;
                bound.expression
            } else if let Some(length) = CollectionLength::named(&name) {
                let position = tokens.call_position(function.name.span(), enclosing)?;
                let arg =
                    crate::program::array::unary_argument(&name, &arguments, tokens, &position)?;
                references.check_argument_names(&arguments, tokens)?;
                if super::closed::is_closed(arg)
                    && let Some(bound) = super::closed::try_projection(program, expression, tokens)?
                {
                    return Ok(bound.into_field(ordinal, alias));
                }
                let input = super::bind_operand(program, arg, references, tokens)?;
                crate::program::collection_length::over_value(
                    length,
                    &mut program.table.type_table,
                    input.expression,
                    tokens,
                    position,
                )?
            } else if let Some(operation) = ArrayReduction::named(&name) {
                references.check_argument_names(&arguments, tokens)?;
                let bound = crate::program::array::reduction::over_table(
                    program,
                    operation,
                    &arguments,
                    tokens,
                    tokens.call_position(function.name.span(), enclosing)?,
                    column,
                )?;
                reduced = bound.reduced;
                before_evaluation = bound.before_evaluation;
                evaluation_failed = bound.evaluation_failed;
                bound.expression
            } else if name == "SORT_ARRAY" {
                references.check_argument_names(&arguments, tokens)?;
                let bound = crate::program::array::sort::over_table(
                    program,
                    &arguments,
                    tokens,
                    tokens.call_position(function.name.span(), enclosing)?,
                    |p, expr| {
                        super::bind_operand(p, expr, references, tokens).map(|v| v.expression)
                    },
                    |p, expr| {
                        super::bind_field(p, expr, None, references, tokens, ordinal)
                            .map(|field| field.value.ty())
                    },
                )?;
                reduced = bound.reduced;
                before_evaluation = bound.before_evaluation;
                bound.expression
            } else if let Some(operation) = ArrayTransform::named(&name) {
                let &[arg] = arguments.as_slice() else {
                    return Err(unsupported("expected one array argument"));
                };
                if super::closed::is_closed(arg)
                    && let Some(bound) = super::closed::try_projection(program, expression, tokens)?
                {
                    return Ok(bound.into_field(ordinal, alias));
                }
                let (input, pretty, diagnostic) =
                    super::bind_operand(program, arg, references, tokens)?.expression;
                let ty = crate::program::array::transform_result_type(
                    operation,
                    &mut program.table.type_table,
                    input.ty(),
                )?;
                (
                    ProjectValue::Call {
                        registry: CALCITE,
                        key: operation.key(),
                        arguments: vec![input.into()],
                        ty,
                        position: ObjectPosition::user(
                            tokens.call_position(function.name.span(), enclosing)?,
                        ),
                    },
                    format!("{name}({pretty})"),
                    format!("({name}({diagnostic}))"),
                )
            } else if let Some(predicate) = FloatPredicate::named(&name) {
                let &[arg] = arguments.as_slice() else {
                    return Err(unsupported(format!("{name} expects one argument")));
                };
                let (input, pretty, diagnostic) = column(arg)?;
                let result =
                    FloatPredicate::result(&types.types[input.ty.0 as usize]).ok_or_else(|| {
                        unsupported("expected a numeric floating-point predicate operand")
                    })?;
                (
                    ProjectValue::Call {
                        registry: CALCITE,
                        key: predicate.key(),
                        arguments: vec![TableOperand::Column(input)],
                        ty: insert_type(types, result),
                        position: ObjectPosition::user(
                            tokens.call_position(function.name.span(), enclosing)?,
                        ),
                    },
                    format!("{name}({pretty})"),
                    format!("{name}({diagnostic})"),
                )
            } else if let Some(truncation) = Truncation::named(&name) {
                let &[value, unit] = arguments.as_slice() else {
                    return Err(unsupported(
                        "expected a temporal column and truncation unit",
                    ));
                };
                if super::closed::is_closed(value)
                    && let Some(bound) = super::closed::try_projection(program, expression, tokens)?
                {
                    return Ok(bound.into_field(ordinal, alias));
                }
                let (input, pretty, diagnostic) =
                    super::bind_operand(program, value, references, tokens)?.expression;
                crate::program::truncation::over_value(
                    &mut program.table.type_table,
                    truncation,
                    unit,
                    input,
                    (pretty, diagnostic),
                    tokens.call_position(function.name.span(), enclosing)?,
                )?
            } else {
                if name != "SIGN" {
                    if let Some(bound) = super::functions::call(
                        program,
                        crate::local_name(&function.name)?,
                        &arguments,
                        references,
                        tokens,
                        tokens.call_position(function.name.span(), enclosing)?,
                    )? {
                        return Ok(ProjectionExpression::new(bound).into_field(ordinal, alias));
                    }
                    return Err(unsupported(format!(
                        "unsupported projected function {name}"
                    )));
                }
                let [source] = arguments.as_slice() else {
                    return Err(unsupported(format!("expected one {name} argument")));
                };
                let (input, pretty, diagnostic) =
                    super::bind_operand(program, source, references, tokens)?.expression;
                let ty = input.ty();
                let kind = &program.table.type_table.types[ty.0 as usize].kind;
                if !matches!(
                    kind,
                    TypeKind::Integer { .. }
                        | TypeKind::Decimal { .. }
                        | TypeKind::Float {
                            flavor: FloatFlavor::Real | FloatFlavor::Double
                        }
                ) {
                    return Err(unsupported(format!("expected a numeric {name} column")));
                }
                let position =
                    ObjectPosition::user(tokens.call_position(function.name.span(), enclosing)?);
                let mut call = ProjectValue::Call {
                    registry: CALCITE,
                    key: SIGN_KEY,
                    arguments: vec![input.into()],
                    ty,
                    position: position.clone(),
                };
                if matches!(kind, TypeKind::Decimal { .. }) {
                    call = call.annotate_decimal(position);
                }
                (
                    call,
                    format!("{name}({pretty})"),
                    format!("{name}({diagnostic})"),
                )
            }
        }
        _ => return Err(unsupported("expression outside the computed table slice")),
    };
    Ok(super::ProjectionExpression {
        reduced,
        before_evaluation,
        evaluation_failed,
        expression: (value, pretty, diagnostic),
    }
    .into_field(ordinal, alias))
}
