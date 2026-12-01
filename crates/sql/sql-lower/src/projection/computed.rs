//! Scalar calls over fields of a projected row.

mod array_filter;
pub(super) use array_filter::LambdaParameter;
mod array_flatten;
mod array_item;
mod array_reduction;
mod array_remove;
mod array_search;
mod array_sort;
mod arrays_overlap;
mod binary_text;
mod case;
mod concat;
mod div_null;
mod float_math;
mod float_predicate;
mod interval_scale;
mod json;
mod logic;
mod map;
mod map_lookup;
mod null_functions;
mod variadic;
pub(super) use map_lookup::warn as warn_map_lookup;
mod pattern;
mod remainder;
mod rounding;
mod runtime_constructor;
mod search;
mod string_slice;
mod text_points;
mod user_function;
use self::json::JsonCall;
pub(super) use array_flatten::warn_untyped_null;
pub(super) use arrays_overlap::warn_array_float_equality;
use arrays_overlap::ArraysOverlap;
use float_math::MathCall;
use float_predicate::FloatTest;
pub(super) use map::warn_duplicate_keys;
pub(super) use rounding::warn_rounding;
use rounding::RoundingCall;
use runtime_constructor::RuntimeConstructor;

use super::{
    array::{ArrayConstructor, CollectionLengthArgument, EmptyArrayCast},
    date_diff::DateDiff,
    interval_count::{cast, Datetime, IntervalCount},
    temporal::{Operation, TemporalCall},
    text_function::TextCall,
};
use crate::{
    closure::ExpressionInputs,
    integer::SignedInteger,
    source_table::{range, ColumnLayout, Ids},
    Error,
};
use feldera_sql_ir::{BinaryOp, TypeKind as CircuitType};
use feldera_sql_rel_model::{
    expression_objects::{ObjectKind, ObjectPosition},
    expressions::ExprId,
    operators::{
        ArrayReduction, BooleanConnective, JsonFunction, OperatorObject, RuntimeFunction,
        Truncation, TruthTest, ABS_KEY, SIGN_KEY,
    },
    program::Program,
    types::{FloatFlavor, Precision, SqlType, TimeZone, TypeKind},
    ValidationLimits,
};
use serde_json::{json, Value};

pub(crate) struct Computed {
    call: Call,
    cast_source: Option<CastSource>,
    pub(super) result: ColumnLayout,
    nullable_output: Option<ColumnLayout>,
    position: Value,
}

#[derive(PartialEq)]
enum CastSource {
    Character,
    Other,
}

pub(crate) enum Operand {
    LambdaParameter(Box<array_filter::LambdaParameter>),
    Column(usize),
    Integer(SignedInteger),
    Literal(Box<super::literal::ProjectedLiteral>),
    Array(Box<ArrayConstructor>),
    ArrayTransform(Box<super::array_transform::ArrayCall>),
    EmptyArray(Box<EmptyArrayCast>),
    Call(Box<Computed>),
}

impl Operand {
    pub(crate) fn from_root(program: &Program, id: ExprId) -> Result<Self, Error> {
        let mut limits = ValidationLimits::default();
        Self::resolve(program, id, &mut limits.references, limits.depth)
    }

    pub(super) fn resolve(
        program: &Program,
        id: ExprId,
        budget: &mut usize,
        depth: usize,
    ) -> Result<Self, Error> {
        if let Some(value) = super::literal::ProjectedLiteral::wrapped(program, id)? {
            return Ok(Self::Literal(Box::new(value)));
        }
        match program.expressions.expressions[id.0 as usize].kind {
            ObjectKind::LambdaRef { .. } => Ok(Self::LambdaParameter(Box::new(
                array_filter::LambdaParameter::resolve(program, id)?,
            ))),
            ObjectKind::InputRef { object } => Ok(Self::Column(
                program.table.objects[object.0 as usize].field as usize,
            )),
            ObjectKind::Literal { ref literal }
                if matches!(
                    literal.value,
                    feldera_sql_rel_model::literals::LiteralValue::Integer { .. }
                ) && matches!(
                    program.table.type_table.types[literal.ty.0 as usize].kind,
                    TypeKind::Integer { signed: true, .. }
                ) =>
            {
                SignedInteger::resolve(program, id).map(Self::Integer)
            }
            ObjectKind::Literal { .. } => super::literal::ProjectedLiteral::resolve(program, id)
                .map(Box::new)
                .map(Self::Literal),
            ObjectKind::Call { .. }
                if let Some(transform) = super::array_transform::ArrayCall::resolve_child(
                    program,
                    &program.expressions.expressions[id.0 as usize],
                    budget,
                    depth,
                )? =>
            {
                Ok(Self::ArrayTransform(Box::new(transform)))
            }
            ObjectKind::Call { .. } if let Some(cast) = EmptyArrayCast::resolve(program, id)? => {
                Ok(Self::EmptyArray(Box::new(cast)))
            }
            ObjectKind::Call { operator, .. }
                if program.expressions.operator_objects
                    [program.expressions.operators[operator.0 as usize].object.0 as usize]
                    == OperatorObject::array_constructor() =>
            {
                ArrayConstructor::resolve_child(program, id, budget, depth)
                    .map(Box::new)
                    .map(Self::Array)
            }
            ObjectKind::Call { .. } => Computed::from_expr(program, id, budget, depth)
                .map(Box::new)
                .map(Self::Call),
            _ => Err(Error(
                "expected a column or integer literal in arithmetic".into(),
            )),
        }
    }

    pub(crate) fn digest(&self) -> String {
        match self {
            Self::LambdaParameter(p) => p.name.clone(),
            Self::Column(index) => format!("${index}"),
            Self::Integer(integer) => integer.digest(),
            Self::Literal(value) => value.digest.clone(),
            Self::Array(array) => array.digest.clone(),
            Self::ArrayTransform(call) => call.digest(),
            Self::EmptyArray(array) => array.digest.clone(),
            Self::Call(call) => call.digest(),
        }
    }

    pub(crate) fn folded_null_test(&self) -> Option<bool> {
        let Self::Call(call) = self else { return None };
        match call.call {
            Call::NullTest {
                negated,
                operand_nullable: false,
                ..
            } => Some(negated),
            _ => None,
        }
    }

    // Composite NULLs lower to array and map constructors, which the Java
    // expression compiler passes through to the binary operator.
    fn comparison_null(&self) -> bool {
        !matches!(self, Self::Literal(value) if matches!(value.ty.kind, TypeKind::Array { .. } | TypeKind::Map { .. }))
            && self.is_null_literal()
    }

    fn is_null_literal(&self) -> bool {
        match self {
            Self::Literal(value) => {
                value.value.is_null() && !matches!(value.ty.kind, TypeKind::Variant {})
            }
            Self::Call(call) => match &call.call {
                Call::Arithmetic {
                    null_result: Some(_),
                    ..
                } => true,
                Call::FloatMath(call) => call.always_null,
                Call::NumericUnary {
                    digest_name: "OCTET_LENGTH",
                    argument,
                    ..
                } => argument.is_null_literal(),
                Call::Comparison {
                    left,
                    right,
                    opcode,
                    ..
                } => {
                    *opcode != "IS_DISTINCT" && (left.comparison_null() || right.comparison_null())
                }
                Call::DivNull(call) => call.is_null_literal(),
                Call::Remainder(call) => call.returns_null_literal(),
                Call::Rounding(call) => call.returns_null_literal(),
                Call::TypedCast {
                    argument,
                    cast_operand: false,
                    ..
                } => argument.is_null_literal(),
                _ => false,
            },
            _ => false,
        }
    }

    // Calcite's SQL printer omits a single cast from character data in a
    // comparison. The Rex digest and the executable expression keep the cast.
    fn comparison_operand(&self, other: &Self) -> &Self {
        let Self::Call(call) = self else { return self };
        if call.cast_source != Some(CastSource::Character)
            || matches!(other, Self::Call(other) if other.cast_source.is_some())
        {
            return self;
        }
        match &call.call {
            Call::Cast { argument, .. } | Call::TypedCast { argument, .. } => argument,
            _ => self,
        }
    }

    // RexCall omits a literal's type when its other operand identifies the
    // same SQL type. Nullability alone does not distinguish the types.
    fn arithmetic_digest(&self, other: &Self, same_type: bool) -> String {
        let other_identifies_type = match other {
            Self::LambdaParameter(_)
            | Self::Column(_)
            | Self::Call(_)
            | Self::ArrayTransform(_)
            | Self::Array(_)
            | Self::EmptyArray(_) => true,
            Self::Integer(integer) => {
                integer.width == feldera_sql_rel_model::types::IntegerWidth::I32
            }
            Self::Literal(literal) => literal.digest == literal.value.digest,
        };
        if same_type && other_identifies_type {
            match self {
                Self::Integer(integer) => return integer.value.to_string(),
                Self::Literal(literal) if !literal.has_wrapper() => {
                    return literal.value.digest.clone();
                }
                _ => {}
            }
        }
        self.digest()
    }

    pub(crate) fn sql(
        &self,
        field: &impl Fn(usize, u8) -> Result<String, Error>,
        min_precedence: u8,
    ) -> Result<String, Error> {
        match self {
            Self::LambdaParameter(p) => Ok(super::quote(&p.name)),
            Self::Column(index) => field(*index, min_precedence),
            Self::Integer(integer) => Ok(integer.value.to_string()),
            Self::Literal(value) if min_precedence > 0 && value.has_wrapper() => Ok(value.sql()),
            Self::Literal(value) => Ok(value.value.sql.clone()),
            Self::Array(array) => array.sql(field),
            Self::ArrayTransform(call) => call.sql(|i| field(i, 0)),
            Self::EmptyArray(array) => Ok(array.sql.clone()),
            Self::Call(call) => {
                let sql = call.sql(field)?;
                if call.precedence() < min_precedence {
                    Ok(format!("({sql})"))
                } else {
                    Ok(sql)
                }
            }
        }
    }

    pub(crate) fn lower(
        &self,
        ids: &mut Ids,
        parameter: &mut dyn ExpressionInputs,
    ) -> Result<Value, Error> {
        match self {
            Self::LambdaParameter(p) => p.read(ids, true),
            Self::Column(index) => parameter.read_owned(ids, *index),
            Self::Integer(integer) => Ok(integer.lower(ids)),
            Self::Literal(value) => value.lower(ids),
            Self::Array(array) => array.lower(ids, parameter),
            Self::ArrayTransform(call) => call.lower(ids, parameter),
            Self::EmptyArray(array) => Ok(array.lower(ids)),
            Self::Call(call) => call.lower(ids, parameter),
        }
    }

    fn lower_cast_source(
        &self,
        ids: &mut Ids,
        row: &mut dyn ExpressionInputs,
    ) -> Result<Value, Error> {
        let source = self.lower(ids, row)?;
        if matches!(self, Self::Call(call) if call.result.needs_clone())
            && matches!(
                source["class"].as_str(),
                Some("DBSPCastExpression" | "DBSPApplyExpression")
            )
        {
            let mut cloned = ids.node("DBSPCloneExpression", &source["position"]);
            cloned["type"] = crate::view::reference(&source["type"])?;
            cloned["expression"] = source;
            Ok(cloned)
        } else {
            Ok(source)
        }
    }
}

#[derive(Clone, Copy)]
enum OperandCast {
    None,
    ResultType,
    RequiredResultType,
}

enum Call {
    Now,
    ArrayFilter(Box<array_filter::ArrayFilter>),
    UserFunction(user_function::UserFunction),
    ArraySlice(Box<super::array_slice::ArraySlice>),
    Concat(concat::Concat),
    Variadic(variadic::VariadicFold),
    Search(search::IntegerRange),
    Pattern(Box<pattern::Pattern>),
    TextPoints(Box<text_points::TextPoints>),
    Comparison {
        left: Operand,
        right: Operand,
        symbol: &'static str,
        opcode: &'static str,
        operand_nullability: [bool; 2],
        widen: Option<Box<(usize, ColumnLayout)>>,
        same_kind: bool,
    },
    TruthTest {
        test: TruthTest,
        argument: Operand,
        nullable: bool,
    },
    Not(Operand),
    Blackbox(Operand),
    Json(Box<JsonCall>),
    NullTest {
        argument: Operand,
        negated: bool,
        operand_nullable: bool,
    },
    Arithmetic {
        left: Operand,
        right: Operand,
        symbol: &'static str,
        opcode: BinaryOp,
        reuse_left_type: bool,
        casts: [OperandCast; 2],
        same_operand_type: bool,
        null_result: Option<Box<SqlType>>,
    },
    DateDiff(Box<DateDiff>),
    Remainder(Box<remainder::Remainder>),
    DivNull(Box<div_null::Division>),
    RuntimeConstructor(Box<RuntimeConstructor>),
    FloatTest(Box<FloatTest>),
    ArrayRemove(Box<array_remove::ArrayRemove>),
    ArraySearch(Box<array_search::ArraySearch>),
    ArrayFlatten(Box<array_flatten::Flatten>),
    ArrayItem(Box<array_item::ArrayItem>),
    ArrayReduction(Box<array_reduction::Reduction>),
    BinaryText(Box<binary_text::Decode>),
    ArraySort(Box<array_sort::ArraySort>),
    Map(map::MapConstructor),
    MapLookup(Box<map_lookup::LookupCall>),
    ArraysOverlap(Box<ArraysOverlap>),
    NegateNumber(Operand),
    TimeInterval {
        time: Operand,
        interval: Operand,
        opcode: BinaryOp,
    },
    Temporal(Box<TemporalCall>),
    Rounding(Box<RoundingCall>),
    IntervalCount(Box<IntervalCount>),
    IntervalScale(Box<interval_scale::IntervalScale>),
    IntervalCast {
        argument: Operand,
        cast_operand: bool,
        digest_type: String,
        sql_type: String,
    },
    TextFunction(Box<TextCall>),
    CollectionLength {
        name: &'static str,
        argument: CollectionLengthArgument,
        runtime: &'static str,
    },
    FloatMath(Box<MathCall>),
    StringSlice(Box<string_slice::SliceCall>),
    SearchedCase(Box<case::SearchedCase>),
    NullFunction(Box<null_functions::NullFunction>),
    Logic(Box<logic::Logic>),
    DatetimeCast(Box<Datetime>),
    Cast {
        argument: Operand,
        sql_type: String,
        required: bool,
    },
    TypedCast {
        argument: Operand,
        sql_type: String,
        digest_type: String,
        required: bool,
        cast_operand: bool,
        from_variant: bool,
        safe: bool,
    },
    NumericUnary {
        digest_name: &'static str,
        argument: Operand,
        function: String,
    },
}

impl Computed {
    pub(crate) fn output_nullable(&self) -> bool {
        self.nullable_output
            .as_ref()
            .unwrap_or(&self.result)
            .nullable()
    }

    pub(crate) fn resolve(program: &Program, id: ExprId) -> Result<Self, Error> {
        let mut limits = ValidationLimits::default();
        Self::from_expr(program, id, &mut limits.references, limits.depth)
    }

    pub(super) fn from_expr(
        program: &Program,
        id: ExprId,
        budget: &mut usize,
        depth: usize,
    ) -> Result<Self, Error> {
        let child_depth = depth
            .checked_sub(1)
            .ok_or_else(|| Error("nested projection exceeds the expression depth limit".into()))?;
        *budget = budget.checked_sub(1).ok_or_else(|| {
            Error("expanded projection exceeds the expression reference limit".into())
        })?;
        let expr = &program.expressions.expressions[id.0 as usize];
        let position = match &expr.position {
            ObjectPosition::Present { position, .. } => Some(position),
            ObjectPosition::Absent {} => None,
        };
        let ObjectKind::Call {
            operator,
            arguments,
        } = &expr.kind
        else {
            return Err(Error("expected a scalar call".into()));
        };
        let operator = program.expressions.operators[operator.0 as usize].object;
        let result = &program.table.type_table.types[expr.ty.0 as usize];
        let object = &program.expressions.operator_objects[operator.0 as usize];
        if let OperatorObject::Function {
            name,
            parameters,
            generated,
            ..
        } = object
        {
            let call = user_function::UserFunction::resolve(
                program,
                name,
                parameters,
                arguments,
                *generated,
                budget,
                child_depth,
            )?;
            return Ok(Self {
                call: Call::UserFunction(call),
                result: crate::functions::layout(program, expr.ty)?,
                nullable_output: None,
                cast_source: None,
                position: position.map_or_else(
                    || range(0, 0, 0, 0),
                    |p| range(p.line, p.column, p.end_line, p.end_column),
                ),
            });
        }
        let OperatorObject::Builtin {
            registry,
            registry_version,
            key,
        } = object
        else {
            return Err(Error("expected a built-in projection operator".into()));
        };
        if registry_version != "1" {
            return Err(Error(
                "unsupported projection operator registry version".into(),
            ));
        }
        let decimal_cast =
            key == "SqlStdOperatorTable.CAST" && matches!(result.kind, TypeKind::Decimal { .. });
        let safe = key == "SqlLibraryOperators.SAFE_CAST";
        let scalar_cast = match (key.as_str(), arguments.as_slice()) {
            ("SqlStdOperatorTable.CAST" | "SqlLibraryOperators.SAFE_CAST", [arg]) => {
                let source = &program.expressions.expressions[arg.0 as usize];
                let input = &program.table.type_table.types[source.ty.0 as usize];
                let widens_nullability =
                    !safe && !input.nullable && result.nullable && input.kind == result.kind;
                let widens_integer = !safe
                    && matches!((&input.kind, &result.kind),
                    (TypeKind::Integer { signed: true, width: from },
                     TypeKind::Integer { signed: true, width: to }) if from.bits() < to.bits());
                let encodes_text = matches!(input.kind, TypeKind::Character { .. })
                    && matches!(result.kind, TypeKind::Binary { .. });
                let castable_literal = matches!(source.kind, ObjectKind::Literal { .. })
                    && (safe
                        || matches!(input.kind, TypeKind::Integer { signed: true, .. })
                        || (matches!(input.kind, TypeKind::Character { .. })
                            && matches!(
                                result.kind,
                                TypeKind::Integer { signed: true, .. }
                                    | TypeKind::Decimal { .. }
                                    | TypeKind::Date {}
                                    | TypeKind::Time { .. }
                                    | TypeKind::Timestamp { .. }
                            ))
                        || matches!(result.kind, TypeKind::Character { .. })
                        || (matches!(input.kind, TypeKind::Decimal { .. })
                            && matches!(result.kind, TypeKind::Integer { signed: true, .. }))
                        || matches!(
                            (&input.kind, &result.kind),
                            (TypeKind::Binary { .. }, TypeKind::Binary { .. })
                        ));
                let collection_cast =
                    matches!(result.kind, TypeKind::Array { .. } | TypeKind::Map { .. })
                        && super::array::widens_collection_nullability(
                            &program.table.type_table,
                            source.ty,
                            expr.ty,
                        )
                        || matches!(
                            (&input.kind, &result.kind),
                            (TypeKind::Array { .. }, TypeKind::Array { .. })
                        ) && super::array::can_cast_array(
                            &program.table.type_table,
                            source.ty,
                            expr.ty,
                        );
                (source.ty == expr.ty
                    || widens_nullability
                    || widens_integer
                    || matches!(source.kind, ObjectKind::Call { .. })
                    || collection_cast
                    || matches!(source.kind, ObjectKind::InputRef { .. } | ObjectKind::LambdaRef { .. })
                    || input.kind.is_scalar_variant_cast_to(&result.kind)
                    || castable_literal
                    || matches!(result.kind, TypeKind::Character { .. })
                    || encodes_text
                    || ((safe
                        || matches!(
                            result.kind,
                            TypeKind::Integer { signed: true, .. }
                                | TypeKind::Float {
                                    flavor: FloatFlavor::Real | FloatFlavor::Double
                                }
                                | TypeKind::Date {}
                                | TypeKind::Time { .. }
                                | TypeKind::Timestamp { .. }
                        ))
                        && program.non_bmp_literal_input(*arg).is_some()))
                    && (position.is_some()
                        || !safe && (castable_literal || encodes_text)
                        || input.kind.is_scalar_variant_cast_to(&result.kind)
                        || widens_nullability
                        || widens_integer)
                    && (!safe || result.nullable)
                    && (!input.nullable || result.nullable)
                    && (collection_cast || input.kind.supports_column_cast_to(&result.kind))
            }
            _ => false,
        };
        let mut operation_nullable = result.nullable;
        let call = match (registry.as_str(), key.as_str(), arguments.as_slice()) {
            ("calcite-s1-fixture", feldera_sql_rel_model::operators::MAP_CONSTRUCTOR_KEY, args) => {
                Call::Map(map::MapConstructor::resolve(
                    program,
                    result,
                    args,
                    budget,
                    child_depth,
                )?)
            }
            (
                "calcite-s1-fixture",
                feldera_sql_rel_model::operators::MapLookup::KEY,
                &[map, key],
            ) => Call::MapLookup(Box::new(map_lookup::LookupCall::resolve(
                program,
                [map, key],
                result,
                budget,
                child_depth,
            )?)),
            ("feldera-s1-builtins", key, &[array, search])
                if let Some(op) = [
                    RuntimeFunction::ArrayContains,
                    RuntimeFunction::ArrayPosition,
                ]
                .into_iter()
                .find(|op| op.key() == key) =>
            {
                Call::ArraySearch(Box::new(array_search::ArraySearch::resolve(
                    program,
                    op,
                    [array, search],
                    result,
                    budget,
                    child_depth,
                )?))
            }
            (
                "feldera-s1-builtins",
                feldera_sql_rel_model::operators::ARRAY_REMOVE_KEY,
                &[array, key],
            ) => Call::ArrayRemove(Box::new(array_remove::ArrayRemove::resolve(
                program,
                [array, key],
                result,
                budget,
                child_depth,
            )?)),
            (
                "feldera-s1-builtins",
                feldera_sql_rel_model::operators::ARRAY_FLATTEN_KEY,
                &[array],
            ) => Call::ArrayFlatten(Box::new(array_flatten::Flatten::resolve(
                program,
                array,
                result,
                budget,
                child_depth,
            )?)),
            ("feldera-s1-builtins", key, &[input])
                if let Some(op) = feldera_sql_rel_model::operators::BinaryText::from_key(key) =>
            {
                Call::BinaryText(Box::new(binary_text::Decode::resolve(
                    program,
                    op,
                    input,
                    result,
                    budget,
                    child_depth,
                )?))
            }
            ("calcite-s1-fixture", feldera_sql_rel_model::operators::SORT_ARRAY_KEY, args) => {
                Call::ArraySort(Box::new(array_sort::ArraySort::resolve(
                    program,
                    args,
                    result,
                    budget,
                    child_depth,
                )?))
            }
            ("calcite-s1-fixture", key, &[array])
                if let Some(op) = ArrayReduction::from_key(key) =>
            {
                Call::ArrayReduction(Box::new(array_reduction::Reduction::resolve(
                    program,
                    op,
                    array,
                    result,
                    budget,
                    child_depth,
                )?))
            }
            ("calcite-s1-fixture", feldera_sql_rel_model::operators::ITEM_KEY, &[array, index]) => {
                Call::ArrayItem(Box::new(array_item::ArrayItem::resolve(
                    program,
                    array,
                    index,
                    result,
                    budget,
                    child_depth,
                )?))
            }
            ("calcite-s1-fixture", "SqlStdOperatorTable.SEARCH", &[column, bounds])
                if matches!(
                    program.table.type_table.types
                        [program.expressions.expressions[column.0 as usize].ty.0 as usize]
                        .kind,
                    TypeKind::Character { .. }
                ) =>
            {
                Call::TextPoints(Box::new(text_points::TextPoints::resolve(
                    program,
                    column,
                    bounds,
                    result,
                    child_depth,
                )?))
            }
            ("calcite-s1-fixture", "SqlStdOperatorTable.SEARCH", &[column, bounds]) => {
                Call::Search(search::IntegerRange::resolve(
                    program,
                    column,
                    bounds,
                    result,
                    budget,
                    child_depth,
                )?)
            }
            ("calcite-s1-fixture", key, args)
                if let Some(function) =
                    feldera_sql_rel_model::operators::FloatMath::from_key(key) =>
            {
                Call::FloatMath(Box::new(MathCall::resolve(
                    function,
                    program,
                    args,
                    result,
                    budget,
                    child_depth,
                )?))
            }
            ("calcite-s1-fixture", key, args)
                if let Some(op) = BooleanConnective::from_key(key) =>
            {
                Call::Logic(Box::new(logic::Logic::resolve(
                    op,
                    program,
                    args,
                    result,
                    budget,
                    child_depth,
                )?))
            }
            (
                "calcite-s1-fixture",
                key @ ("SqlStdOperatorTable.LIKE" | "SqlLibraryOperators.ILIKE"),
                args,
            ) => {
                let name = if key == "SqlStdOperatorTable.LIKE" {
                    "LIKE"
                } else {
                    "ILIKE"
                };
                Call::Pattern(Box::new(pattern::Pattern::resolve(
                    program,
                    name,
                    args,
                    result,
                    budget,
                    child_depth,
                )?))
            }
            (
                "calcite-s1-fixture",
                "SqlStdOperatorTable.COALESCE" | "SqlStdOperatorTable.NULLIF",
                args,
            ) => Call::NullFunction(Box::new(null_functions::NullFunction::resolve(
                program,
                key,
                args,
                result,
                budget,
                child_depth,
            )?)),
            ("calcite-s1-fixture", "SqlLibraryOperators.REPEAT", args) => {
                Call::StringSlice(Box::new(string_slice::SliceCall::repeat(
                    program,
                    args,
                    result,
                    budget,
                    child_depth,
                )?))
            }
            (
                "calcite-s1-fixture",
                key @ ("SqlLibraryOperators.GREATEST" | "SqlLibraryOperators.LEAST"),
                args,
            ) => Call::Variadic(variadic::VariadicFold::resolve(
                program,
                if key == "SqlLibraryOperators.GREATEST" {
                    "GREATEST"
                } else {
                    "LEAST"
                },
                args,
                result,
                budget,
                child_depth,
            )?),
            (_, _, args)
                if let Some(op) =
                    feldera_sql_rel_model::operators::ArrayCombination::from_operator(object) =>
            {
                if !op.accepts_arity(args.len()) {
                    return Err(Error(format!("invalid {} operand count", op.name)));
                }
                Call::Variadic(variadic::VariadicFold::resolve(
                    program,
                    op.name,
                    args,
                    result,
                    budget,
                    child_depth,
                )?)
            }
            ("calcite-s1-fixture", key, args)
                if let Some(op) =
                    feldera_sql_rel_model::operators::Concatenation::from_key(key) =>
            {
                Call::Concat(concat::Concat::resolve(
                    op,
                    program,
                    args,
                    result,
                    budget,
                    child_depth,
                )?)
            }
            ("calcite-s1-fixture", "SqlStdOperatorTable.CASE", args) => {
                Call::SearchedCase(Box::new(case::SearchedCase::resolve(
                    program,
                    args,
                    result,
                    budget,
                    child_depth,
                )?))
            }
            (
                "calcite-s1-fixture",
                key @ ("SqlStdOperatorTable.CHAR_LENGTH" | "SqlStdOperatorTable.OCTET_LENGTH"),
                &[arg],
            ) => {
                let input = &program.table.type_table.types
                    [program.expressions.expressions[arg.0 as usize].ty.0 as usize];
                let (digest_name, runtime) = match (key, &input.kind) {
                    ("SqlStdOperatorTable.CHAR_LENGTH", TypeKind::Character { .. }) => {
                        ("CHAR_LENGTH", "char_length")
                    }
                    ("SqlStdOperatorTable.OCTET_LENGTH", TypeKind::Binary { .. }) => {
                        ("OCTET_LENGTH", "octet_length")
                    }
                    _ => return Err(Error("incompatible length function operand".into())),
                };
                if !matches!(
                    result.kind,
                    TypeKind::Integer {
                        signed: true,
                        width: feldera_sql_rel_model::types::IntegerWidth::I32
                    }
                ) || input.nullable && !result.nullable
                {
                    return Err(Error("expected an INTEGER length result".into()));
                }
                operation_nullable = input.nullable;
                Call::NumericUnary {
                    digest_name,
                    argument: Operand::resolve(program, arg, budget, child_depth)?,
                    function: format!("{runtime}{}", if input.nullable { "N" } else { "_" }),
                }
            }
            ("calcite-s1-fixture", key, args)
                if let Some(function) =
                    feldera_sql_rel_model::operators::StringSlice::from_key(key) =>
            {
                let call = string_slice::SliceCall::resolve(
                    program,
                    function,
                    args,
                    result,
                    budget,
                    child_depth,
                )?;
                operation_nullable = call.nullable;
                Call::StringSlice(Box::new(call))
            }
            ("calcite-s1-fixture", key, args) if let Some(name) = rounding::name(key) => {
                Call::Rounding(Box::new(RoundingCall::resolve(
                    program,
                    name,
                    args,
                    result,
                    budget,
                    child_depth,
                )?))
            }
            (registry, key, args)
                if let Some(function) = JsonFunction::from_key(key)
                    && registry == function.registry() =>
            {
                Call::Json(Box::new(JsonCall::resolve(
                    program,
                    function,
                    args,
                    result,
                    budget,
                    child_depth,
                )?))
            }
            ("feldera-s1-builtins", feldera_sql_rel_model::operators::BLACKBOX_KEY, &[arg]) => {
                if expr.ty != program.expressions.expressions[arg.0 as usize].ty {
                    return Err(Error("BLACKBOX must preserve its argument type".into()));
                }
                Call::Blackbox(Operand::resolve(program, arg, budget, child_depth)?)
            }
            ("calcite-s1-fixture", "SqlStdOperatorTable.NOT", &[arg]) => {
                let input = &program.expressions.expressions[arg.0 as usize];
                if input.ty != expr.ty || !matches!(result.kind, TypeKind::Boolean {}) {
                    return Err(Error(
                        "NOT requires a matching Boolean operand and result".into(),
                    ));
                }
                Call::Not(Operand::resolve(program, arg, budget, child_depth)?)
            }
            ("calcite-s1-fixture", "SqlStdOperatorTable.EXTRACT", &[unit, value]) => {
                Call::Temporal(Box::new(TemporalCall::resolve(
                    program,
                    Operation::Extract,
                    [unit, value],
                    result,
                    budget,
                    child_depth,
                )?))
            }
            ("calcite-s1-fixture", key, &[value, unit])
                if let Some(function) = key
                    .strip_prefix("SqlLibraryOperators.")
                    .and_then(Truncation::named) =>
            {
                Call::Temporal(Box::new(TemporalCall::resolve(
                    program,
                    Operation::Truncate(function),
                    [unit, value],
                    result,
                    budget,
                    child_depth,
                )?))
            }
            ("calcite-s1-fixture", key, &[id])
                if let Some(predicate) = key
                    .strip_prefix("SqlLibraryOperators.")
                    .and_then(feldera_sql_rel_model::operators::FloatPredicate::named) =>
            {
                Call::FloatTest(Box::new(FloatTest::resolve(
                    program,
                    predicate,
                    id,
                    result,
                    budget,
                    child_depth,
                )?))
            }
            (
                "feldera-s1-builtins",
                feldera_sql_rel_model::operators::ARRAYS_OVERLAP_KEY,
                &[left, right],
            ) => Call::ArraysOverlap(Box::new(ArraysOverlap::resolve(
                program,
                [left, right],
                result,
                budget,
                child_depth,
            )?)),
            ("feldera-s1-builtins", key, args)
                if let Some(function) = [
                    RuntimeFunction::Sequence,
                    RuntimeFunction::MakeDate,
                    RuntimeFunction::MakeTime,
                    RuntimeFunction::MakeTimestamp,
                ]
                .into_iter()
                .find(|function| function.key() == key) =>
            {
                Call::RuntimeConstructor(Box::new(RuntimeConstructor::resolve(
                    program,
                    function,
                    args,
                    result,
                    budget,
                    child_depth,
                )?))
            }
            ("calcite-s1-fixture", "SqlLibraryOperators.DATEDIFF", &[unit, start, end]) => {
                Call::DateDiff(Box::new(DateDiff::resolve(
                    program,
                    [unit, start, end],
                    result,
                )?))
            }
            (
                "calcite-s1-fixture",
                key @ ("SqlStdOperatorTable.UNARY_MINUS"
                | "SqlStdOperatorTable.CHECKED_UNARY_MINUS"),
                &[arg],
            ) if expr.ty == program.expressions.expressions[arg.0 as usize].ty
                && match key {
                    "SqlStdOperatorTable.UNARY_MINUS" => matches!(
                        result.kind,
                        TypeKind::Decimal { .. }
                            | TypeKind::Float {
                                flavor: FloatFlavor::Real | FloatFlavor::Double
                            }
                    ),
                    _ => matches!(result.kind, TypeKind::Integer { signed: true, .. }),
                } =>
            {
                Call::NegateNumber(Operand::resolve(program, arg, budget, child_depth)?)
            }
            (
                "calcite-s1-fixture",
                "SqlStdOperatorTable.CAST" | "SqlLibraryOperators.SAFE_CAST",
                &[arg],
            ) if decimal_cast || scalar_cast => {
                let source = &program.expressions.expressions[arg.0 as usize];
                let input = &program.table.type_table.types[source.ty.0 as usize];
                if !scalar_cast
                    && (!input.kind.supports_column_cast_to(&result.kind)
                        && !matches!(input.kind, TypeKind::Null {})
                        || (input.nullable && !result.nullable))
                {
                    return Err(Error(
                        "invalid operand type or nullability for decimal CAST".into(),
                    ));
                }
                // DBSP stores a TIME or TIMESTAMP at one precision.
                let precision_only = matches!(
                    (&input.kind, &result.kind),
                    (TypeKind::Time { .. }, TypeKind::Time { .. })
                        | (TypeKind::Timestamp { .. }, TypeKind::Timestamp { .. })
                );
                Call::TypedCast {
                    argument: Operand::resolve(program, arg, budget, child_depth)?,
                    sql_type: crate::values::type_name::format_type(
                        &program.table.type_table,
                        expr.ty,
                        crate::values::type_name::Spelling::CastSql,
                    )?,
                    digest_type: crate::values::type_name::format_type(
                        &program.table.type_table,
                        expr.ty,
                        crate::values::type_name::Spelling::LiteralDigest,
                    )?,
                    required: !result.nullable,
                    safe,
                    from_variant: matches!(input.kind, TypeKind::Variant {}),
                    cast_operand: source.ty != expr.ty
                        && !(input.nullable == result.nullable && precision_only),
                }
            }
            ("calcite-s1-fixture", "SqlStdOperatorTable.CAST", &[arg])
                if matches!(
                    result.kind,
                    TypeKind::Float {
                        flavor: FloatFlavor::Real | FloatFlavor::Double
                    }
                ) && matches!(
                    program.expressions.expressions[arg.0 as usize].kind,
                    ObjectKind::Literal { .. }
                ) =>
            {
                let value = super::literal::ProjectedLiteral::resolve(program, arg)?;
                if value.ty.nullable != result.nullable
                    || !matches!(
                        value.ty.kind,
                        TypeKind::Character { .. }
                            | TypeKind::Integer { .. }
                            | TypeKind::Float { .. }
                            | TypeKind::Decimal { .. }
                    )
                {
                    return Err(Error("unexpected floating-point cast operand".into()));
                }
                Call::Cast {
                    argument: Operand::Literal(Box::new(value)),
                    sql_type: crate::values::type_name::render(&program.table.type_table, expr.ty)?,
                    required: !result.nullable,
                }
            }
            ("calcite-s1-fixture", "SqlStdOperatorTable.CAST", &[arg])
                if matches!(result.kind, TypeKind::Integer { signed: false, .. })
                    && !result.nullable
                    && matches!(
                        program.expressions.expressions[arg.0 as usize].kind,
                        ObjectKind::Literal { .. }
                    ) =>
            {
                Call::Cast {
                    argument: Operand::Integer(SignedInteger::resolve(program, arg)?),
                    sql_type: crate::values::type_name::render(&program.table.type_table, expr.ty)?,
                    required: true,
                }
            }
            ("calcite-s1-fixture", "SqlStdOperatorTable.CAST", &[arg])
                if let Some(sql_type) = scalar_cast_name(
                    &program.table.type_table.types
                        [program.expressions.expressions[arg.0 as usize].ty.0 as usize],
                    result,
                ) =>
            {
                Call::Cast {
                    argument: Operand::resolve(program, arg, budget, child_depth)?,
                    sql_type: sql_type.into(),
                    required: !result.nullable,
                }
            }
            ("calcite-s1-fixture", "SqlStdOperatorTable.CAST", &[arg])
                if let TypeKind::Time {
                    precision: Precision::Specified(p),
                    zone: TimeZone::None,
                } = result.kind =>
            {
                let value = match super::literal::ProjectedLiteral::wrapped(program, arg)? {
                    Some(value) => value,
                    None => super::literal::ProjectedLiteral::resolve(program, arg)?,
                };
                if !matches!(value.ty.kind, TypeKind::Character { .. })
                    || value.ty.nullable
                    || result.nullable
                    || p > 9
                {
                    return Err(Error(
                        "expected a required character literal cast to local TIME".into(),
                    ));
                }
                Call::Cast {
                    argument: Operand::Literal(Box::new(value)),
                    sql_type: format!("TIME({p})"),
                    required: true,
                }
            }
            ("calcite-s1-fixture", "SqlStdOperatorTable.CAST", &[arg])
                if let TypeKind::Interval { start, .. } = result.kind =>
            {
                let types = &program.table.type_table;
                let source =
                    &types.types[program.expressions.expressions[arg.0 as usize].ty.0 as usize];
                if !matches!(source.kind, TypeKind::Interval { start: from, .. } if from.is_year_month() == start.is_year_month())
                {
                    return Err(Error("interval cast crosses storage families".into()));
                }
                let cast_operand =
                    !ColumnLayout::scalar(result)?.same_stream_type(&ColumnLayout::scalar(source)?);
                let mut digest_type = crate::values::type_name::render(types, expr.ty)?;
                if !result.nullable {
                    digest_type.push_str(" NOT NULL");
                }
                Call::IntervalCast {
                    argument: Operand::resolve(program, arg, budget, child_depth)?,
                    cast_operand,
                    digest_type,
                    sql_type: crate::values::type_name::format_type(
                        types,
                        expr.ty,
                        crate::values::type_name::Spelling::CastSql,
                    )?,
                }
            }
            ("calcite-s1-fixture", "SqlStdOperatorTable.CAST", [_])
                if matches!(result.kind, TypeKind::Timestamp { .. }) =>
            {
                Call::DatetimeCast(Box::new(Datetime::resolve(program, id)?))
            }
            ("calcite-s1-fixture", "SqlStdOperatorTable.CAST", &[arg])
                if matches!(
                    program.table.type_table.types
                        [program.expressions.expressions[arg.0 as usize].ty.0 as usize]
                        .kind,
                    TypeKind::Interval { .. }
                ) && matches!(result.kind, TypeKind::Integer { signed: true, .. }) =>
            {
                Call::IntervalCount(Box::new(IntervalCount::resolve(
                    program,
                    id,
                    budget,
                    child_depth,
                )?))
            }
            ("calcite-s1-fixture", "SqlStdOperatorTable.CAST", &[arg]) => {
                let source = &program.expressions.expressions[arg.0 as usize];
                let types = &program.table.type_table;
                return Err(Error(format!(
                    "unsupported projection CAST from {} to {}",
                    crate::values::type_name::render(types, source.ty)?,
                    crate::values::type_name::render(types, expr.ty)?
                )));
            }
            (
                "calcite-s1-fixture",
                key @ ("SqlStdOperatorTable.IS_NULL" | "SqlStdOperatorTable.IS_NOT_NULL"),
                &[arg],
            ) => {
                let source = &program.expressions.expressions[arg.0 as usize];
                if result.nullable || !matches!(result.kind, TypeKind::Boolean {}) {
                    return Err(Error(
                        "expected a required BOOLEAN result in the null test".into(),
                    ));
                }
                Call::NullTest {
                    argument: Operand::resolve(program, arg, budget, child_depth)?,
                    negated: key == "SqlStdOperatorTable.IS_NOT_NULL",
                    operand_nullable: program.table.type_table.types[source.ty.0 as usize].nullable,
                }
            }
            ("calcite-s1-fixture", key, &[arg]) if let Some(test) = TruthTest::from_key(key) => {
                let source = &program.table.type_table.types
                    [program.expressions.expressions[arg.0 as usize].ty.0 as usize];
                if !matches!(source.kind, TypeKind::Boolean {})
                    || !matches!(result.kind, TypeKind::Boolean {})
                    || result.nullable
                {
                    return Err(Error(format!(
                        "{} requires a Boolean operand and a nonnullable Boolean result",
                        test.sql
                    )));
                }
                Call::TruthTest {
                    test,
                    argument: Operand::resolve(program, arg, budget, child_depth)?,
                    nullable: source.nullable,
                }
            }
            ("calcite-s1-fixture", op, &[left, right])
                if matches!(result.kind, TypeKind::Boolean {}) =>
            {
                let (symbol, opcode) = match op {
                    "SqlStdOperatorTable.IS_DISTINCT_FROM" => ("IS DISTINCT FROM", "IS_DISTINCT"),
                    "SqlStdOperatorTable.IS_NOT_DISTINCT_FROM" => {
                        ("IS NOT DISTINCT FROM", "IS_DISTINCT")
                    }
                    _ => crate::integer::comparison(op)
                        .ok_or_else(|| Error("unsupported Boolean binary projection".into()))?,
                };
                let ty = |id: ExprId| {
                    &program.table.type_table.types
                        [program.expressions.expressions[id.0 as usize].ty.0 as usize]
                };
                let lhs = ty(left);
                let rhs = ty(right);
                operation_nullable = opcode != "IS_DISTINCT" && (lhs.nullable || rhs.nullable);
                let text_ordering = !matches!(opcode, "EQ" | "NEQ" | "IS_DISTINCT")
                    && matches!(
                        (&lhs.kind, &rhs.kind),
                        (TypeKind::Character { .. }, TypeKind::Character { .. })
                    )
                    && !lhs.kind.has_different_charset(&rhs.kind);
                let widen = if lhs.kind == rhs.kind && lhs.kind.supports_direct_comparison()
                    || text_ordering
                {
                    None
                } else if let (
                    TypeKind::Integer {
                        signed: true,
                        width: a,
                    },
                    TypeKind::Integer {
                        signed: true,
                        width: b,
                    },
                ) = (&lhs.kind, &rhs.kind)
                {
                    let (index, narrow, wide) = if a.bits() < b.bits() {
                        (0, lhs, rhs)
                    } else {
                        (1, rhs, lhs)
                    };
                    Some(Box::new((
                        index,
                        ColumnLayout::scalar(&SqlType {
                            kind: wide.kind.clone(),
                            ..narrow.clone()
                        })?,
                    )))
                } else if matches!(lhs.kind, TypeKind::Null {})
                    || matches!(rhs.kind, TypeKind::Null {})
                {
                    None
                } else {
                    return Err(Error("incompatible comparison operands".into()));
                };
                if !result.nullable && operation_nullable {
                    return Err(Error(
                        "nullable comparison requires a nullable result".into(),
                    ));
                }
                Call::Comparison {
                    left: Operand::resolve(program, left, budget, child_depth)?,
                    right: Operand::resolve(program, right, budget, child_depth)?,
                    symbol,
                    opcode,
                    operand_nullability: [lhs.nullable, rhs.nullable],
                    same_kind: lhs.kind == rhs.kind,
                    widen,
                }
            }
            (
                "calcite-s1-fixture",
                key @ ("SqlStdOperatorTable.DATETIME_PLUS" | "SqlStdOperatorTable.MINUS_DATE"),
                &[time, interval],
            ) if matches!(
                result.kind,
                TypeKind::Date {} | TypeKind::Time { .. } | TypeKind::Timestamp { .. }
            ) =>
            {
                let ty = |id: ExprId| {
                    &program.table.type_table.types
                        [program.expressions.expressions[id.0 as usize].ty.0 as usize]
                };
                let derived = ty(time).kind.datetime_interval_result(&ty(interval).kind);
                if derived.as_ref() != Some(&result.kind)
                    || result.nullable != (ty(time).nullable || ty(interval).nullable)
                {
                    return Err(Error(
                        "expected compatible TIME and INTERVAL operands".into(),
                    ));
                }
                Call::TimeInterval {
                    time: Operand::resolve(program, time, budget, child_depth)?,
                    interval: Operand::resolve(program, interval, budget, child_depth)?,
                    opcode: if key == "SqlStdOperatorTable.DATETIME_PLUS" {
                        BinaryOp::Add
                    } else {
                        BinaryOp::Sub
                    },
                }
            }
            (
                "calcite-s1-fixture",
                key @ ("SqlStdOperatorTable.CHECKED_MULTIPLY"
                | "SqlStdOperatorTable.CHECKED_DIVIDE"),
                &[number, unit],
            ) if matches!(result.kind, TypeKind::Interval { .. }) => {
                Call::IntervalScale(Box::new(interval_scale::IntervalScale::resolve(
                    program,
                    [number, unit],
                    result,
                    if key == "SqlStdOperatorTable.CHECKED_DIVIDE" {
                        BinaryOp::DivInterval
                    } else {
                        BinaryOp::MulInterval
                    },
                    budget,
                    child_depth,
                )?))
            }
            (
                "feldera-s1-builtins",
                feldera_sql_rel_model::operators::DIV_NULL_KEY,
                &[left, right],
            ) => Call::DivNull(Box::new(div_null::Division::resolve(
                program,
                [left, right],
                result,
                budget,
                child_depth,
            )?)),
            ("calcite-s1-fixture", "SqlStdOperatorTable.MOD", &[left, right]) => {
                Call::Remainder(Box::new(remainder::Remainder::resolve(
                    program,
                    [left, right],
                    result,
                    budget,
                    child_depth,
                )?))
            }
            ("calcite-s1-fixture", op, &[left, right]) => {
                let name = match result.kind {
                    TypeKind::Integer { .. } => op.strip_prefix("SqlStdOperatorTable.CHECKED_"),
                    TypeKind::Decimal { .. }
                    | TypeKind::Float {
                        flavor: FloatFlavor::Real | FloatFlavor::Double,
                    } => op.strip_prefix("SqlStdOperatorTable."),
                    _ => None,
                };
                let (symbol, opcode) = match name {
                    Some("PLUS") => ("+", BinaryOp::Add),
                    Some("MINUS") => ("-", BinaryOp::Sub),
                    Some("MULTIPLY") => ("*", BinaryOp::Mul),
                    Some("DIVIDE") => ("/", BinaryOp::Div),
                    _ => return Err(Error("unsupported arithmetic projection operator".into())),
                };
                let ty = |id: ExprId| {
                    let ty = program.expressions.expressions[id.0 as usize].ty;
                    &program.table.type_table.types[ty.0 as usize]
                };
                let left_type = ty(left);
                let right_type = ty(right);
                operation_nullable = left_type.nullable || right_type.nullable;
                let inferred = match (&left_type.kind, &right_type.kind) {
                    (TypeKind::Null {}, other) | (other, TypeKind::Null {}) => {
                        other.common_numeric_operand(other).cloned()
                    }
                    (left, right)
                        if opcode == BinaryOp::Div
                            && matches!(result.kind, TypeKind::Float { .. }) =>
                    {
                        left.quotient(right)
                    }
                    (left, right) => left.arithmetic_result(symbol, right),
                };
                if inferred.as_ref() != Some(&result.kind) {
                    return Err(Error(
                        "arithmetic result differs from its inferred SQL type".into(),
                    ));
                }
                // DBSP permits different decimal precisions in a single operation.
                // Mixed integer and decimal operands use the inferred result type.
                let decimals = matches!(left_type.kind, TypeKind::Decimal { .. })
                    && matches!(right_type.kind, TypeKind::Decimal { .. });
                let casts = [left_type, right_type].map(|ty| {
                    if decimals || ty.kind == result.kind {
                        OperandCast::None
                    } else if ty.nullable == operation_nullable {
                        OperandCast::ResultType
                    } else {
                        OperandCast::RequiredResultType
                    }
                });
                if !result.nullable && operation_nullable {
                    return Err(Error(
                        "nullable arithmetic requires a nullable result".into(),
                    ));
                }
                let left = Operand::resolve(program, left, budget, child_depth)?;
                let right = Operand::resolve(program, right, budget, child_depth)?;
                let null_result = [&left, &right]
                    .iter()
                    .any(|arg| arg.is_null_literal())
                    .then(|| Box::new(result.clone()));
                Call::Arithmetic {
                    left,
                    right,
                    null_result,
                    symbol,
                    opcode,
                    casts,
                    same_operand_type: left_type.kind == right_type.kind,
                    reuse_left_type: opcode == BinaryOp::Div
                        && left_type.kind == right_type.kind
                        && left_type.nullable == operation_nullable,
                }
            }
            ("calcite-s1-fixture", key, &[arg])
                if let Some(length) =
                    feldera_sql_rel_model::operators::CollectionLength::from_key(key) =>
            {
                let node = &program.expressions.expressions[arg.0 as usize];
                let ty = &program.table.type_table.types[node.ty.0 as usize];
                let (expected, runtime) = length
                    .signature(ty)
                    .ok_or_else(|| Error(format!("unsupported {} operand type", length.name)))?;
                if result.kind != expected.kind || result.nullable != expected.nullable {
                    return Err(Error(format!("unexpected {} result type", length.name)));
                }
                let argument = match ty.kind {
                    TypeKind::Array { .. } => {
                        CollectionLengthArgument::Array(super::array::ArrayArgument::resolve_child(
                            program,
                            arg,
                            budget,
                            child_depth,
                        )?)
                    }
                    TypeKind::Map { .. } => CollectionLengthArgument::Map(Operand::resolve(
                        program,
                        arg,
                        budget,
                        child_depth,
                    )?),
                    TypeKind::Null {} if matches!(node.kind, ObjectKind::Literal { .. }) => {
                        CollectionLengthArgument::UntypedNull
                    }
                    _ => return Err(Error(format!("unsupported {} operand", length.name))),
                };
                Call::CollectionLength {
                    name: length.name,
                    runtime,
                    argument,
                }
            }
            (
                "feldera-s1-builtins",
                feldera_sql_rel_model::operators::FINITE_OR_NULL_KEY,
                &[arg],
            ) => {
                let input = &program.table.type_table.types
                    [program.expressions.expressions[arg.0 as usize].ty.0 as usize];
                let suffix = match input.kind {
                    TypeKind::Float {
                        flavor: FloatFlavor::Real,
                    } => "f",
                    TypeKind::Float {
                        flavor: FloatFlavor::Double,
                    } => "d",
                    _ => return Err(Error("FINITE_OR_NULL requires REAL or DOUBLE".into())),
                };
                if !result.nullable || input.kind != result.kind {
                    return Err(Error(
                        "FINITE_OR_NULL requires a nullable result of its operand type".into(),
                    ));
                }
                let nullable = if input.nullable { "N" } else { "" };
                Call::NumericUnary {
                    digest_name: "finite_or_null",
                    argument: Operand::resolve(program, arg, budget, child_depth)?,
                    function: format!("finite_or_null_{suffix}{nullable}"),
                }
            }
            ("feldera-s1-builtins", ABS_KEY, &[arg]) | ("calcite-s1-fixture", SIGN_KEY, &[arg]) => {
                let digest_name = if key == ABS_KEY { "abs" } else { "SIGN" };
                let input_ty = program.expressions.expressions[arg.0 as usize].ty;
                let input = &program.table.type_table.types[input_ty.0 as usize];
                operation_nullable = input.nullable;
                if input.kind != result.kind || (input.nullable && !result.nullable) {
                    return Err(Error(format!(
                        "{digest_name} result differs from its operand type"
                    )));
                }
                let suffix = match input.kind {
                    TypeKind::Integer { width, signed } => {
                        format!("{}{}", if signed { "i" } else { "u" }, width.bits())
                    }
                    TypeKind::Float {
                        flavor: FloatFlavor::Real,
                    } => "f".into(),
                    TypeKind::Float {
                        flavor: FloatFlavor::Double,
                    } => "d".into(),
                    TypeKind::Decimal { .. } => "SqlDecimal".into(),
                    _ => return Err(Error(format!("unsupported {digest_name} operand type"))),
                };
                let nullable = if input.nullable { "N" } else { "" };
                Call::NumericUnary {
                    digest_name,
                    argument: Operand::resolve(program, arg, budget, child_depth)?,
                    function: format!("{}_{suffix}{nullable}", digest_name.to_ascii_lowercase()),
                }
            }
            (
                "feldera-s1-builtins",
                feldera_sql_rel_model::operators::ARRAY_FILTER_KEY,
                &[array, lambda],
            ) => Call::ArrayFilter(Box::new(array_filter::ArrayFilter::resolve(
                program,
                array,
                lambda,
                result,
                budget,
                child_depth,
            )?)),
            ("feldera-s1-builtins", feldera_sql_rel_model::operators::NOW_KEY, &[])
                if !result.nullable
                    && matches!(
                        result.kind,
                        TypeKind::Timestamp {
                            zone: TimeZone::None,
                            precision: Precision::Specified(6)
                        }
                    ) =>
            {
                Call::Now
            }
            ("feldera-s1-builtins", feldera_sql_rel_model::operators::ARRAY_SLICE_KEY, args) => {
                Call::ArraySlice(Box::new(super::array_slice::ArraySlice::resolve(
                    program,
                    expr,
                    args,
                    budget,
                    child_depth,
                )?))
            }
            ("feldera-s1-builtins", key, args) if key != ABS_KEY => {
                let function = feldera_sql_rel_model::operators::TextFunction::from_key(key)
                    .ok_or_else(|| {
                        Error(format!("unsupported Feldera projection function {key}"))
                    })?;
                Call::TextFunction(Box::new(TextCall::resolve(
                    program,
                    function,
                    args,
                    result,
                    budget,
                    child_depth,
                )?))
            }
            _ => return Err(Error("unsupported projection call".into())),
        };
        // SEARCH expansion can introduce nullable comparisons inside a
        // non-null Rex predicate. The filter wraps the expanded result.
        let output_nullable = match &call {
            Call::Search(range) => range.expanded_nullable(),
            Call::Logic(logic) => result.nullable || logic.expanded_nullable(),
            _ => result.nullable,
        };
        if output_nullable != result.nullable {
            operation_nullable = output_nullable;
        }
        Ok(Self {
            call,
            cast_source: match (key.as_str(), arguments.as_slice()) {
                ("SqlStdOperatorTable.CAST", &[child]) => {
                    let ty = program.expressions.expressions[child.0 as usize].ty;
                    Some(
                        if matches!(
                            program.table.type_table.types[ty.0 as usize].kind,
                            TypeKind::Character { .. }
                        ) {
                            CastSource::Character
                        } else {
                            CastSource::Other
                        },
                    )
                }
                _ => None,
            },
            result: ColumnLayout::lower(
                &program
                    .table
                    .type_table
                    .column_type_of(&SqlType {
                        nullable: operation_nullable,
                        ..result.clone()
                    })
                    .ok_or_else(|| Error("unsupported projected result type".into()))?,
            )?,
            nullable_output: (output_nullable != operation_nullable)
                .then(|| ColumnLayout::scalar(result))
                .transpose()?,
            position: position.map_or_else(
                || range(0, 0, 0, 0),
                |p| range(p.line, p.column, p.end_line, p.end_column),
            ),
        })
    }

    pub(crate) fn digest(&self) -> String {
        match self.call {
            Call::DivNull(ref call) => {
                let [left, right] = &call.operands;
                format!("div_null({}, {})", left.digest(), right.digest())
            }
            Call::Now => "now()".into(),
            Call::ArrayFilter(ref fun) => fun.digest(),
            Call::UserFunction(ref fun) => fun.digest(),
            Call::ArraySlice(ref call) => call.digest(),
            Call::Concat(ref fun) => fun.digest(),
            Call::Variadic(ref fun) => fun.digest(),
            Call::Search(ref range) => range.digest(),
            Call::Pattern(ref pattern) => pattern.digest(),
            Call::TextPoints(ref points) => points.digest(),
            Call::Arithmetic {
                ref left,
                ref right,
                symbol,
                same_operand_type,
                ..
            } => format!(
                "{symbol}({}, {})",
                left.arithmetic_digest(right, same_operand_type),
                right.arithmetic_digest(left, same_operand_type)
            ),
            Call::Comparison {
                ref left,
                ref right,
                symbol,
                same_kind,
                ..
            } => format!(
                "{symbol}({}, {})",
                left.arithmetic_digest(right, same_kind),
                right.arithmetic_digest(left, same_kind)
            ),
            Call::NullTest {
                ref argument,
                negated,
                ..
            } => format!(
                "{}({})",
                if negated { "IS NOT NULL" } else { "IS NULL" },
                argument.digest()
            ),
            Call::Not(ref arg) => format!("NOT({})", arg.digest()),
            Call::TruthTest {
                ref test,
                ref argument,
                ..
            } => format!("{}({})", test.sql, argument.digest()),
            Call::Temporal(ref call) => call.digest(),
            Call::TimeInterval {
                ref time,
                ref interval,
                opcode,
            } => {
                let symbol = if opcode == BinaryOp::Add { '+' } else { '-' };
                format!("{symbol}({}, {})", time.digest(), interval.digest())
            }
            Call::RuntimeConstructor(ref call) => call.digest(),
            Call::Blackbox(ref arg) => format!("blackbox({})", arg.digest()),
            Call::Json(ref call) => call.digest(),
            Call::FloatTest(ref call) => call.digest(),
            Call::ArrayItem(ref call) => call.digest(),
            Call::Map(ref map) => map.digest(),
            Call::MapLookup(ref lookup) => lookup.digest(),
            Call::ArraySort(ref call) => call.digest(),
            Call::BinaryText(ref call) => call.digest(),
            Call::ArrayRemove(ref call) => call.digest(),
            Call::ArraySearch(ref call) => call.digest(),
            Call::ArrayFlatten(ref call) => call.digest(),
            Call::ArrayReduction(ref call) => call.digest(),
            Call::ArraysOverlap(ref call) => call.digest(),
            Call::NegateNumber(ref value) => format!("-({})", value.digest()),
            Call::Remainder(ref call) => call.digest(),
            Call::DateDiff(ref call) => call.render(false),
            Call::Rounding(ref call) => call.digest(),
            Call::TextFunction(ref call) => call.digest(),
            Call::IntervalCast {
                ref argument,
                ref digest_type,
                ..
            } => format!("CAST({}):{digest_type}", argument.digest()),
            Call::IntervalScale(ref product) => format!(
                "{}({}, {})",
                product.symbol(),
                product.operands()[0].digest(),
                product.operands()[1].digest()
            ),
            Call::IntervalCount(ref count) => count.digest(),
            Call::DatetimeCast(ref value) => value.digest(),
            Call::CollectionLength {
                name, ref argument, ..
            } => format!("{name}({})", argument.digest()),
            Call::NumericUnary {
                digest_name,
                ref argument,
                ..
            } => format!("{digest_name}({})", argument.digest()),
            Call::TypedCast {
                ref argument,
                safe: true,
                ..
            } => format!("SAFE_CAST({})", argument.digest()),
            Call::TypedCast {
                ref argument,
                digest_type: ref sql_type,
                required,
                ..
            }
            | Call::Cast {
                ref argument,
                ref sql_type,
                required,
            } => {
                let suffix = if required { " NOT NULL" } else { "" };
                format!("CAST({}):{sql_type}{suffix}", argument.digest())
            }
            Call::FloatMath(ref call) => call.digest(),
            Call::SearchedCase(ref call) => call.digest(),
            Call::NullFunction(ref call) => call.digest(),
            Call::Logic(ref call) => call.digest(),
            Call::StringSlice(ref call) => call.digest(),
        }
    }

    pub(crate) fn precedence(&self) -> u8 {
        match self.call {
            Call::Concat(ref concat) => concat.precedence(),
            Call::Arithmetic {
                opcode: BinaryOp::Add | BinaryOp::Sub,
                ..
            } => 3,
            Call::Arithmetic { .. } | Call::IntervalScale(_) => 4,
            Call::Comparison { .. } | Call::TextPoints(_) | Call::Pattern(_) => 2,
            Call::TruthTest { .. } | Call::NullTest { .. } => 1,
            Call::Not(_) | Call::Search(_) | Call::Logic(_) => 0,
            _ => u8::MAX,
        }
    }

    pub(crate) fn sql(
        &self,
        column: &impl Fn(usize, u8) -> Result<String, Error>,
    ) -> Result<String, Error> {
        Ok(match self.call {
            Call::DivNull(ref call) => {
                let [left, right] = &call.operands;
                format!(
                    "DIV_NULL({}, {})",
                    left.sql(column, 0)?,
                    right.sql(column, 0)?
                )
            }
            Call::Now => "NOW()".into(),
            Call::ArrayFilter(ref fun) => fun.sql(column)?,
            Call::UserFunction(ref fun) => fun.sql(column)?,
            Call::ArraySlice(ref call) => call.sql(|i| column(i, 0))?,
            Call::Concat(ref fun) => fun.sql(column)?,
            Call::Variadic(ref fun) => fun.sql(column)?,
            Call::Search(ref range) => range.sql(column)?,
            Call::Pattern(ref pattern) => pattern.sql(column, false)?,
            Call::TextPoints(ref points) => points.sql(column)?,
            Call::Arithmetic {
                ref left,
                ref right,
                symbol,
                ..
            } => format!(
                "{} {symbol} {}",
                left.sql(column, self.precedence())?,
                right.sql(column, self.precedence() + 1)?
            ),
            Call::Comparison {
                ref left,
                ref right,
                symbol,
                ..
            } => format!(
                "{} {symbol} {}",
                left.comparison_operand(right)
                    .sql(column, self.precedence())?,
                right
                    .comparison_operand(left)
                    .sql(column, self.precedence() + 1)?
            ),
            Call::NullTest {
                ref argument,
                negated,
                ..
            } => format!(
                "{} {}",
                match argument {
                    Operand::Literal(literal) if literal.has_wrapper() => literal.sql(),
                    _ => argument.sql(column, self.precedence() + 1)?,
                },
                if negated { "IS NOT NULL" } else { "IS NULL" }
            ),
            Call::Not(ref arg) => {
                if let Operand::Call(call) = arg {
                    if let Call::Pattern(pattern) = &call.call {
                        return pattern.sql(column, true);
                    }
                }
                let sql = arg.sql(column, self.precedence())?;
                if matches!(arg, Operand::Call(call) if matches!(call.call, Call::Logic(_))) {
                    format!("NOT ({sql})")
                } else {
                    format!("NOT {sql}")
                }
            }
            Call::TruthTest {
                ref test,
                ref argument,
                ..
            } => format!("{} {}", argument.sql(column, self.precedence())?, test.sql),
            Call::Temporal(ref call) => call.sql(column)?,
            Call::TimeInterval {
                ref time,
                ref interval,
                opcode,
            } => {
                let symbol = if opcode == BinaryOp::Add { '+' } else { '-' };
                format!(
                    "({} {symbol} {})",
                    time.sql(column, 0)?,
                    interval.sql(column, 0)?
                )
            }
            Call::RuntimeConstructor(ref call) => call.sql(column)?,
            Call::Blackbox(ref arg) => format!("BLACKBOX({})", arg.sql(column, 0)?),
            Call::Json(ref call) => call.sql(column)?,
            Call::FloatTest(ref call) => call.sql(column)?,
            Call::ArrayItem(ref call) => call.sql(column)?,
            Call::Map(ref map) => map.sql(column)?,
            Call::MapLookup(ref lookup) => lookup.sql(column)?,
            Call::ArraySort(ref call) => call.sql(column)?,
            Call::BinaryText(ref call) => call.sql(column)?,
            Call::ArrayRemove(ref call) => call.sql(column)?,
            Call::ArraySearch(ref call) => call.sql(column)?,
            Call::ArrayFlatten(ref call) => call.sql(column)?,
            Call::ArrayReduction(ref call) => call.sql(column)?,
            Call::ArraysOverlap(ref call) => call.sql(|index| column(index, 0))?,
            Call::NegateNumber(ref value) => format!("- {}", value.sql(column, self.precedence())?),
            Call::Remainder(ref call) => call.sql(column)?,
            Call::DateDiff(ref call) => call.render(true),
            Call::Rounding(ref call) => call.sql(column)?,
            Call::TextFunction(ref call) => call.sql(column)?,
            Call::IntervalCast {
                ref argument,
                ref sql_type,
                ..
            } => format!("CAST({} AS {sql_type})", argument.sql(column, 0)?),
            Call::IntervalScale(ref product) => format!(
                "{} {} {}",
                product.operands()[0].sql(column, 4)?,
                product.symbol(),
                product.operands()[1].sql(column, 5)?
            ),
            Call::IntervalCount(ref count) => count.sql(column)?,
            Call::DatetimeCast(ref value) => value.sql(),
            Call::CollectionLength {
                name, ref argument, ..
            } => format!("{name}({})", argument.sql(column)?),
            Call::NumericUnary {
                digest_name,
                ref argument,
                ..
            } => format!(
                "{}({})",
                digest_name.to_ascii_uppercase(),
                argument.sql(column, 0)?
            ),
            Call::TypedCast {
                ref argument,
                ref sql_type,
                safe: true,
                ..
            } => format!("SAFE_CAST({} AS {sql_type})", argument.sql(column, 0)?),
            Call::TypedCast {
                ref argument,
                ref sql_type,
                ..
            }
            | Call::Cast {
                ref argument,
                ref sql_type,
                ..
            } => format!("CAST({} AS {sql_type})", argument.sql(column, 0)?),
            Call::FloatMath(ref call) => call.sql(column)?,
            Call::SearchedCase(ref call) => call.sql(column)?,
            Call::NullFunction(ref call) => call.sql(column)?,
            Call::Logic(ref call) => call.sql(column)?,
            Call::StringSlice(ref call) => call.sql(column)?,
        })
    }

    pub(crate) fn lower(
        &self,
        ids: &mut Ids,
        parameter: &mut dyn ExpressionInputs,
    ) -> Result<Value, Error> {
        // Java lowers any call with SQL NULL as its result type to a NULL literal.
        if self.result.is_null_type() {
            let mut literal = ids.generated("DBSPNullLiteral");
            literal["type"] = self.result.node(ids);
            return Ok(literal);
        }
        let expr = match self.call {
            Call::Now => self.apply(ids, "now", vec![]),
            Call::ArrayFilter(ref fun) => fun.lower(ids, self, parameter)?,
            Call::UserFunction(ref fun) => fun.lower(ids, self, parameter)?,
            Call::ArraySlice(ref call) => call.lower(ids, parameter)?,
            Call::Concat(ref fun) => fun.lower(ids, self, parameter)?,
            Call::Variadic(ref fun) => fun.lower(ids, self, parameter)?,
            Call::Search(ref range) => range.lower(ids, parameter, &self.position)?,
            Call::Pattern(ref pattern) => pattern.lower(ids, parameter, self)?,
            Call::TextPoints(ref points) => points.lower(ids, parameter, &self.position)?,
            Call::Comparison {
                ref left,
                ref right,
                opcode,
                ..
            } if opcode != "IS_DISTINCT" && (left.comparison_null() || right.comparison_null()) => {
                let mut value = ids.generated("DBSPBoolLiteral");
                value["type"] = self.result.type_node_with_origin(ids, true);
                value
            }
            Call::NumericUnary {
                digest_name: "OCTET_LENGTH",
                ref argument,
                ..
            } if argument.is_null_literal() => {
                let mut value = ids.generated("DBSPI32Literal");
                value["type"] = self.result.type_node_with_origin(ids, true);
                value
            }
            Call::Comparison {
                ref left,
                ref right,
                opcode,
                symbol,
                operand_nullability,
                ref widen,
                ..
            } => {
                // An equality index can make a nullable key required before
                // this comparison runs. Cast its actual result to the Rex type.
                let nullable = |operand: &Operand, declared: bool| match operand {
                    Operand::Column(i) => parameter.field_nullable(*i),
                    _ => Ok(declared),
                };
                let nullable = opcode != "IS_DISTINCT"
                    && (nullable(left, operand_nullability[0])?
                        || nullable(right, operand_nullability[1])?);
                let mut expr = ids.node("DBSPBinaryExpression", &self.position);
                expr["type"] = ids.singleton(CircuitType::Bool, "BOOL", nullable);
                let mut operands = [left.lower(ids, parameter)?, right.lower(ids, parameter)?];
                if let Some(widen) = widen {
                    // TypeCompiler.reduceType takes the common integer type's origin from the left input.
                    let generated = !matches!(left, Operand::Column(_))
                        && operands[0]["type"].get("position").is_none();
                    let (index, layout) = widen.as_ref();
                    let ty = layout.type_node_with_origin(ids, generated);
                    let source = operands[*index].take();
                    operands[*index] = cast(ids, &self.position, source, ty);
                }
                let [lhs, rhs] = operands;
                expr["left"] = lhs;
                expr["right"] = rhs;
                expr["opcode"] = opcode.into();
                if symbol == "IS NOT DISTINCT FROM" {
                    let mut negated = ids.node("DBSPUnaryExpression", &self.position);
                    negated["type"] = expr["type"].take();
                    expr["type"] = crate::view::reference(&negated["type"])?;
                    negated["source"] = expr;
                    negated["opcode"] = "NOT".into();
                    negated
                } else if !nullable && self.result.nullable() {
                    let declared = self.result.node(ids);
                    cast(ids, &self.position, expr, declared)
                } else {
                    expr
                }
            }
            Call::NullTest {
                negated,
                operand_nullable: false,
                ..
            } => crate::values::scalar::boolean_literal(ids, negated),
            Call::NullTest {
                ref argument,
                negated,
                ..
            } => {
                let sql_null = match argument {
                    Operand::Literal(value) => value.value.is_null(),
                    Operand::Call(call) if let Call::Json(json) = &call.call => {
                        json.returns_sql_null()
                    }
                    other => other.is_null_literal(),
                };
                let test = if sql_null {
                    crate::values::scalar::boolean_literal(ids, true)
                } else {
                    let value = match argument {
                        Operand::Column(index) => parameter.read(ids, *index)?,
                        _ => argument.lower(ids, parameter)?,
                    };
                    if value["class"] == "DBSPNullLiteral" {
                        crate::values::scalar::boolean_literal(ids, true)
                    } else {
                        null_test(ids, value)
                    }
                };
                if negated {
                    negate_null_test(ids, test, &self.position)
                } else {
                    test
                }
            }
            Call::Not(ref argument) | Call::NegateNumber(ref argument) => {
                let mut source = argument.lower(ids, parameter)?;
                let ty = crate::view::reference(&source["type"])?;
                let mut expr = ids.node("DBSPUnaryExpression", &self.position);
                expr["type"] = std::mem::replace(&mut source["type"], ty);
                expr["source"] = source;
                expr["opcode"] = if matches!(self.call, Call::Not(_)) {
                    "NOT"
                } else {
                    "NEG"
                }
                .into();
                expr
            }
            Call::TruthTest {
                ref test,
                ref argument,
                nullable,
            } => {
                let mut value = argument.lower(ids, parameter)?;
                let nullable = match argument {
                    Operand::Column(index) => parameter.field_nullable(*index)?,
                    _ => nullable,
                };
                let mut node = ids.node("DBSPUnaryExpression", &self.position);
                node["type"] = required_boolean_type(ids, &mut value, nullable, parameter)?;
                node["opcode"] = test.opcode.into();
                node["source"] = value;
                node
            }
            Call::Arithmetic {
                null_result: Some(ref ty),
                ..
            } => {
                let mut layout = self.result.node(ids);
                crate::values::scalar::ScalarLiteral::resolve(
                    ty,
                    &feldera_sql_rel_model::literals::LiteralValue::Null {},
                )?
                .expression(ids, ty, &mut layout, None)?
            }
            Call::Arithmetic {
                ref left,
                ref right,
                opcode,
                reuse_left_type,
                casts,
                ..
            } => {
                let mut expr = ids.node("DBSPBinaryExpression", &self.position);
                let floating = opcode == BinaryOp::Div && self.result.is_floating_point();
                let float_type = floating.then(|| self.result.node(ids));
                let mut lhs = left.lower(ids, parameter)?;
                let rhs = right.lower(ids, parameter)?;
                // Division uses the common operand type. When nullability
                // already matches, Java shares the left operand's type object.
                expr["type"] = if let Some(ty) = float_type {
                    ty
                } else if reuse_left_type {
                    let reference = crate::view::reference(&lhs["type"])?;
                    std::mem::replace(&mut lhs["type"], reference)
                } else if opcode != BinaryOp::Div {
                    self.result.node(ids)
                } else if matches!(left, Operand::Integer(_)) {
                    // Division inherits the generated source of a literal dividend.
                    self.result.type_node_with_origin(ids, true)
                } else {
                    self.result.type_node(ids)
                };
                // S2 replay reads the result type before either operand can refer to it.
                expr["left"] = lhs;
                expr["right"] = rhs;
                expr["opcode"] = opcode.wire_name().into();
                for (field, operand_cast) in ["left", "right"].into_iter().zip(casts) {
                    // The widened operand keeps its own nullability. A required
                    // operand in a nullable operation gets a distinct type object.
                    let ty = match operand_cast {
                        OperandCast::None => continue,
                        OperandCast::ResultType => crate::view::reference(&expr["type"])?,
                        OperandCast::RequiredResultType => {
                            let mut ty = self
                                .result
                                .type_node_with_origin(ids, expr["type"]["sourceEmpty"] == true);
                            ty["mayBeNull"] = false.into();
                            ty
                        }
                    };
                    let source = expr[field].take();
                    expr[field] = cast(ids, &self.position, source, ty);
                }
                expr
            }
            Call::CollectionLength {
                runtime,
                ref argument,
                ..
            } => {
                let value = argument.lower(ids, parameter)?;
                self.apply(ids, runtime, vec![value])
            }
            Call::Temporal(ref call) => call.lower(ids, self, parameter)?,
            Call::TimeInterval {
                interval: Operand::Literal(ref value),
                ..
            } if value.value.is_null() => {
                runtime_constructor::null_datetime(ids, self.result.circuit_type())?
            }
            Call::TimeInterval {
                ref time,
                ref interval,
                opcode,
            } => {
                // makeBinaryExpression applies strict NULL propagation after
                // lowering its operands, even when relational folding is off.
                let left = time.lower(ids, parameter)?;
                if matches!(
                    left["class"].as_str(),
                    Some("DBSPTimeLiteral" | "DBSPTimestampLiteral" | "DBSPDateLiteral")
                ) && left.get("value").is_none()
                {
                    left
                } else {
                    let mut expr = ids.node("DBSPTimeAddSub", &self.position);
                    expr["type"] = self.result.node(ids);
                    expr["left"] = left;
                    expr["right"] = interval.lower(ids, parameter)?;
                    expr["opcode"] = opcode.wire_name().into();
                    expr
                }
            }
            Call::RuntimeConstructor(ref call) => call.lower(ids, self, parameter)?,
            Call::Json(ref call) => call.lower(ids, self, parameter)?,
            Call::Blackbox(ref arg) => {
                let mut value = arg.lower(ids, parameter)?;
                if self.result.is_null_type() {
                    value
                } else {
                    // Java uses the operand's type object as the result type of BLACKBOX.
                    let type_ref = crate::view::reference(&value["type"])?;
                    let ty = std::mem::replace(&mut value["type"], type_ref);
                    self.apply_typed(ids, "blackbox", vec![value], |_| ty)
                }
            }
            Call::FloatTest(ref call) => call.lower(ids, self, parameter)?,
            Call::ArrayItem(ref call) => call.lower(ids, self, parameter)?,
            Call::Map(ref map) => map.lower(ids, self, parameter)?,
            Call::MapLookup(ref lookup) => lookup.lower(ids, self, parameter)?,
            Call::ArraySort(ref call) => call.lower(ids, self, parameter)?,
            Call::BinaryText(ref call) => call.lower(ids, self, parameter)?,
            Call::ArrayRemove(ref call) => call.lower(ids, self, parameter)?,
            Call::ArraySearch(ref call) => call.lower(ids, self, parameter)?,
            Call::ArrayFlatten(ref call) => call.lower(ids, self, parameter)?,
            Call::ArrayReduction(ref call) => call.lower(ids, self, parameter)?,
            Call::ArraysOverlap(ref call) => call.lower(ids, self, parameter)?,
            Call::Remainder(ref call) => call.lower(ids, self, parameter)?,
            Call::DateDiff(ref call) => call.lower(ids, self)?,
            Call::Rounding(ref call) => call.lower(ids, parameter, self)?,
            Call::TextFunction(ref call) => call.lower(ids, self, parameter)?,
            Call::DatetimeCast(ref value) => value.lower(ids),
            Call::IntervalScale(ref product) => product.lower(ids, self, parameter)?,
            Call::IntervalCast {
                ref argument,
                cast_operand,
                ..
            } => {
                let source = argument.lower(ids, parameter)?;
                if cast_operand {
                    let ty = self.result.node(ids);
                    cast(ids, &self.position, source, ty)
                } else {
                    source
                }
            }
            Call::IntervalCount(ref count) => {
                let ty = self.result.node(ids);
                count.lower(ids, parameter, ty)?
            }
            Call::TypedCast {
                ref argument,
                cast_operand,
                from_variant,
                safe,
                ..
            } => {
                let source = argument.lower_cast_source(ids, parameter)?;
                if cast_operand {
                    let ty = self.result.node(ids);
                    let mut expr = cast(ids, &self.position, source, ty);
                    if safe || from_variant {
                        expr["safe"] = "SqlSafe".into();
                    }
                    expr
                } else {
                    source
                }
            }
            Call::NumericUnary {
                ref argument,
                ref function,
                ..
            } => {
                let argument = argument.lower(ids, parameter)?;
                self.apply(ids, function, vec![argument])
            }
            Call::Cast { ref argument, .. } => {
                let source = argument.lower(ids, parameter)?;
                let ty = self.result.node(ids);
                cast(ids, &self.position, source, ty)
            }
            Call::DivNull(ref call) => call.lower(ids, self, parameter)?,
            Call::FloatMath(ref call) => call.lower(ids, parameter, self)?,
            Call::SearchedCase(ref call) => call.lower(ids, parameter, self)?,
            Call::NullFunction(ref call) => call.lower(ids, parameter, self)?,
            Call::Logic(ref call) => call.lower(ids, parameter, self)?,
            Call::StringSlice(ref call) => call.lower(ids, parameter, self)?,
        };
        Ok(if let Some(output) = &self.nullable_output {
            let ty = output.node(ids);
            cast(ids, &self.position, expr, ty)
        } else {
            expr
        })
    }

    pub(super) fn cast_null_index(&self, ids: &mut Ids, value: Value) -> Value {
        let mut ty = ids.generated("DBSPTypeInteger");
        ty["width"] = 32.into();
        ty["signed"] = true.into();
        ty["code"] = "INT32".into();
        ty["mayBeNull"] = true.into();
        cast(ids, &self.position, value, ty)
    }

    pub(super) fn apply(&self, ids: &mut Ids, identifier: &str, arguments: Vec<Value>) -> Value {
        self.apply_typed(ids, identifier, arguments, |ids| self.result.node(ids))
    }

    fn apply_typed(
        &self,
        ids: &mut Ids,
        identifier: &str,
        arguments: Vec<Value>,
        ty: impl FnOnce(&mut Ids) -> Value,
    ) -> Value {
        let function = function_path(ids, identifier);
        let mut expr = ids.node("DBSPApplyExpression", &self.position);
        expr["function"] = function;
        expr["arguments"] = arguments.into();
        expr["type"] = ty(ids);
        expr
    }
}

pub(super) fn function_path(ids: &mut Ids, identifier: &str) -> Value {
    let ty = ids.singleton(CircuitType::Any, "ANY", false);
    typed_function_path(ids, identifier, ty)
}

fn typed_function_path(ids: &mut Ids, identifier: &str, ty: Value) -> Value {
    let mut segment = ids.generated("DBSPSimplePathSegment");
    segment["identifier"] = identifier.into();
    segment["genericArgs"] = json!([]);
    let mut path = ids.generated("DBSPPath");
    path["components"] = vec![segment].into();
    let mut function = ids.generated("DBSPPathExpression");
    function["path"] = path;
    function["type"] = ty;
    function
}

fn scalar_cast_name(input: &SqlType, result: &SqlType) -> Option<&'static str> {
    match (&input.kind, &result.kind) {
        (
            TypeKind::Integer {
                width,
                signed: true,
            },
            TypeKind::Integer {
                width: target,
                signed: true,
            },
        ) if (input.nullable == result.nullable && width.bits() < target.bits())
            || (!input.nullable && result.nullable && width == target) =>
        {
            Some(target.signed_sql_name())
        }
        (
            TypeKind::Date {},
            TypeKind::Timestamp {
                precision: Precision::Specified(6),
                zone: TimeZone::None,
            },
        ) if input.nullable == result.nullable => Some("TIMESTAMP(6)"),
        _ => None,
    }
}

/// A truth test on a required operand shares its type node. Removing
/// nullability preserves the source of the operand's type.
fn required_boolean_type(
    ids: &mut Ids,
    value: &mut Value,
    nullable: bool,
    row: &dyn ExpressionInputs,
) -> Result<Value, Error> {
    if !nullable {
        let ty = crate::view::reference(&value["type"])?;
        return Ok(std::mem::replace(&mut value["type"], ty));
    }
    let mut ty = if let Some(origin) = row.type_position(&value["type"]) {
        ids.node("DBSPTypeBool", origin)
    } else {
        ids.generated("DBSPTypeBool")
    };
    ty["code"] = "BOOL".into();
    ty["mayBeNull"] = false.into();
    Ok(ty)
}

/// IS NULL inherits its operand's position. The NOT wrapper carries the
/// predicate's position and its own Boolean type.
fn null_test(ids: &mut Ids, operand: Value) -> Value {
    let mut ty = ids.generated("DBSPTypeBool");
    ty["code"] = "BOOL".into();
    ty["mayBeNull"] = false.into();
    let mut test = match operand.get("position") {
        Some(origin) => ids.node("DBSPIsNullExpression", origin),
        None => ids.generated("DBSPIsNullExpression"),
    };
    test["expression"] = operand;
    test["type"] = ty;
    test
}

fn negate_null_test(ids: &mut Ids, test: Value, position: &Value) -> Value {
    let mut result = ids.node("DBSPTypeBool", &range(0, 0, 0, 0));
    result["code"] = "BOOL".into();
    result["mayBeNull"] = false.into();
    let mut negate = ids.node("DBSPUnaryExpression", position);
    negate["opcode"] = "NOT".into();
    negate["type"] = result;
    negate["source"] = test;
    negate
}
