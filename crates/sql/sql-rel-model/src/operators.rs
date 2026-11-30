//! Resolved operator objects, separate from each call's instantiated signature.
//!
//! Builtins resolve in trusted registries. Type constructors are declarative
//! objects: their qualified names and declared types are transported explicitly.
//! Object IDs preserve sharing without interning equal declarations by name.

mod array_combine;
mod array_reduction;
mod array_transform;
mod arrays_overlap;
mod binary_text;
mod collection_length;
mod date_diff;
mod extract;
mod float_math;
mod float_predicate;
mod json;
mod map_lookup;
mod result;
mod string_slice;
mod text_function;
mod truncation;
mod truth_test;
pub use array_combine::ArrayCombination;
pub use array_reduction::ArrayReduction;
pub use array_transform::ArrayTransform;
pub use binary_text::BinaryText;
pub use collection_length::CollectionLength;
pub use date_diff::DateDiffUnit;
pub use extract::extract_operand;
pub use float_math::FloatMath;
pub use float_predicate::FloatPredicate;
pub use json::JsonFunction;
pub use map_lookup::MapLookup;
pub use result::FunctionResult;
pub use string_slice::StringSlice;
pub use text_function::TextFunction;
pub use truncation::Truncation;
pub use truth_test::{BooleanConnective, TruthTest};

use crate::{
    TypeId, TypeTable, ValidationError,
    expressions::{BindingId, ExprId, ScopeId},
    source::{Origin, SourceId},
};
use schemars::JsonSchema;
use serde::{Deserialize, Serialize};

#[derive(Clone, Copy, Debug, Deserialize, Eq, Hash, JsonSchema, PartialEq, Serialize)]
#[serde(transparent)]
pub struct OperatorObjectId(pub u32);

#[derive(Clone, Debug, Deserialize, Eq, JsonSchema, PartialEq, Serialize)]
#[serde(tag = "kind", rename_all = "snake_case", deny_unknown_fields)]
pub enum OperatorObject {
    /// A separately allocated, stateless SUM0. The standard-table singleton
    /// continues to use Builtin; equal fresh objects must not be interned.
    SumZero {},
    Builtin {
        registry: String,
        registry_version: String,
        key: String,
    },
    TypeConstructor {
        name: QualifiedName,
        declared_type: TypeId,
    },
    RowConstructor {
        name: String,
        fields: RowFieldNames,
    },
    AggregateFunction {
        name: QualifiedName,
        return_type: TypeId,
        parameters: Vec<FunctionParameter>,
        linear: bool,
    },
    Function {
        name: String,
        return_type: TypeId,
        parameters: Vec<FunctionParameter>,
        generated: bool,
        origin: Origin,
        diagnostic: DiagnosticSource,
        body: FunctionBody,
    },
}

#[derive(Clone, Debug, Deserialize, Eq, JsonSchema, PartialEq, Serialize)]
#[serde(deny_unknown_fields)]
pub struct FunctionParameter {
    pub name: String,
    pub index: u32,
    pub ty: TypeId,
}

/// Text used in diagnostics, never an executable function body or SQL fallback.
#[derive(Clone, Debug, Deserialize, Eq, JsonSchema, PartialEq, Serialize)]
#[serde(deny_unknown_fields)]
pub struct DiagnosticSource {
    pub origin: Origin,
    pub text: String,
    pub internal_text: String,
    pub empty: bool,
}

#[derive(Clone, Debug, Deserialize, Eq, JsonSchema, PartialEq, Serialize)]
#[serde(tag = "kind", rename_all = "snake_case", deny_unknown_fields)]
pub enum FunctionBody {
    External {},
    /// Body in the whole-plan object graph. Its input/source environment is
    /// explicit and isolated from callers' lambda frames.
    ObjectSql {
        environment: crate::expression_objects::EnvironmentId,
        root: ExprId,
        source: FunctionSource,
    },
    Sql {
        scope: ScopeId,
        input: BindingId,
        root: ExprId,
        source: FunctionSource,
    },
}

#[derive(Clone, Debug, Deserialize, Eq, JsonSchema, PartialEq, Serialize)]
#[serde(tag = "kind", rename_all = "snake_case", deny_unknown_fields)]
pub enum FunctionSource {
    Inherited {},
    Captured { source: SourceId },
}

/// A missing list means default names for every field. Null entries in an
/// explicit list request the default name for those individual fields.
#[derive(Clone, Debug, Deserialize, Eq, JsonSchema, PartialEq, Serialize)]
#[serde(tag = "kind", rename_all = "snake_case", deny_unknown_fields)]
pub enum RowFieldNames {
    Absent {},
    Present { names: Vec<Option<String>> },
}

/// Retain both the overall name position and the optional component positions.
/// An absent component-position list is distinct from a list of absent origins.
#[derive(Clone, Debug, Deserialize, Eq, JsonSchema, PartialEq, Serialize)]
#[serde(deny_unknown_fields)]
pub struct QualifiedName {
    pub names: Vec<String>,
    pub position: NamePosition,
    pub components: ComponentPositions,
}

#[derive(Clone, Debug, Deserialize, Eq, JsonSchema, PartialEq, Serialize)]
#[serde(deny_unknown_fields)]
pub struct NamePosition {
    pub origin: Origin,
    pub quoted: bool,
}

#[derive(Clone, Debug, Deserialize, Eq, JsonSchema, PartialEq, Serialize)]
#[serde(tag = "kind", rename_all = "snake_case", deny_unknown_fields)]
pub enum ComponentPositions {
    Absent {},
    Present { positions: Vec<NamePosition> },
}

pub const INTERNAL_REGISTRY: &str = "feldera-s1-internals";
pub const NON_BMP_LITERAL_KEY: &str = "non-bmp-literal";
/// Registry key used at S1 for Feldera's ABS function.
pub const ABS_KEY: &str = "org.dbsp.sqlCompiler.compiler.frontend.calciteCompiler.functions.CustomFunctions$AbsFunction#abs";

pub const DIV_NULL_KEY: &str = "org.dbsp.sqlCompiler.compiler.frontend.calciteCompiler.functions.CustomFunctions$DivNullFunction#div_null";
pub const FINITE_OR_NULL_KEY: &str = "org.dbsp.sqlCompiler.compiler.frontend.calciteCompiler.functions.CustomFunctions$FiniteOrNullFunction#finite_or_null";

pub const NOW_KEY: &str = "org.dbsp.sqlCompiler.compiler.frontend.calciteCompiler.functions.CustomFunctions$NowFunction#now";
pub const SIGN_KEY: &str = "SqlStdOperatorTable.SIGN";
/// Registry key for Calcite's SPLIT function.
mod concat;
pub use concat::Concatenation;
pub const SPLIT_KEY: &str = "SqlLibraryOperators.SPLIT";
pub const SORT_ARRAY_KEY: &str = "SqlLibraryOperators.SORT_ARRAY";
pub const ITEM_KEY: &str = "SqlStdOperatorTable.ITEM";
pub const MAP_CONSTRUCTOR_KEY: &str = "SqlStdOperatorTable.MAP_VALUE_CONSTRUCTOR";
pub const ARRAY_CONSTRUCTOR_KEY: &str = "SqlStdOperatorTable.ARRAY_VALUE_CONSTRUCTOR";
pub const SEQUENCE_KEY: &str = "org.dbsp.sqlCompiler.compiler.frontend.calciteCompiler.functions.CustomFunctions$SequenceFunction#sequence";
pub const ARRAY_SLICE_KEY: &str = "org.dbsp.sqlCompiler.compiler.frontend.calciteCompiler.functions.CustomFunctions$ArraySliceFunction#array_slice";

pub const ARRAY_AGG_KEY: &str = "array-aggregate";
pub const ARRAY_FILTER_KEY: &str = "org.dbsp.sqlCompiler.compiler.frontend.calciteCompiler.functions.ArrayFilterFunction#array_filter";
pub const ARRAY_POSITION_KEY: &str = "org.dbsp.sqlCompiler.compiler.frontend.calciteCompiler.functions.CustomFunctions$ArrayPositionFunction#array_position";
pub const ARRAY_CONTAINS_KEY: &str = "org.dbsp.sqlCompiler.compiler.frontend.calciteCompiler.functions.CustomFunctions$ArrayContainsFunction#array_contains";
pub const ARRAY_REMOVE_KEY: &str = "org.dbsp.sqlCompiler.compiler.frontend.calciteCompiler.functions.CustomFunctions$ArrayRemoveFunction#array_remove";
pub const ARRAY_FLATTEN_KEY: &str = "org.dbsp.sqlCompiler.compiler.frontend.calciteCompiler.functions.ArrayFlattenFunction#array_flatten";
pub const ARRAYS_OVERLAP_KEY: &str = "org.dbsp.sqlCompiler.compiler.frontend.calciteCompiler.functions.CustomFunctions$ArraysOverlapFunction#arrays_overlap";
pub const BLACKBOX_KEY: &str = "org.dbsp.sqlCompiler.compiler.frontend.calciteCompiler.functions.CustomFunctions$BlackboxFunction#blackbox";

pub const MAKE_DATE_KEY: &str = "org.dbsp.sqlCompiler.compiler.frontend.calciteCompiler.functions.CustomFunctions$MakeDateFunction#make_date";
pub const MAKE_TIME_KEY: &str = "org.dbsp.sqlCompiler.compiler.frontend.calciteCompiler.functions.CustomFunctions$MakeTimeFunction#make_time";
pub const MAKE_TIMESTAMP_KEY: &str = "org.dbsp.sqlCompiler.compiler.frontend.calciteCompiler.functions.CustomFunctions$MakeTimestampFunction#make_timestamp";

/// When nested arrays differ only in element nullability, comparison uses
/// the nullable component while retaining the outer array's own nullability.
pub fn common_array_component(
    types: &TypeTable,
    left: &crate::types::TypeKind,
    right: &crate::types::TypeKind,
) -> Option<TypeId> {
    use crate::types::TypeKind;
    let (
        TypeKind::Array {
            element: l,
            cardinality: a,
        },
        TypeKind::Array {
            element: r,
            cardinality: b,
        },
    ) = (left, right)
    else {
        return None;
    };
    let lhs = types.types.get(l.0 as usize)?;
    let rhs = types.types.get(r.0 as usize)?;
    (a == b && lhs.kind == rhs.kind).then_some(if rhs.nullable && !lhs.nullable {
        *r
    } else {
        *l
    })
}

/// Feldera scalar calls that keep their validated argument types until runtime lowering.
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub enum RuntimeFunction {
    Abs,
    DivNull,
    FiniteOrNull,
    Json(JsonFunction),
    BinaryText(BinaryText),
    ArrayFlatten,
    ArrayPosition,
    ArrayContains,
    ArrayRemove,
    ArraysOverlap,
    ArraySlice,
    Sequence,
    Blackbox,
    MakeDate,
    MakeTime,
    MakeTimestamp,
}

impl RuntimeFunction {
    pub fn named(name: &str) -> Option<Self> {
        match name {
            "BIN2UTF8" => Some(Self::BinaryText(BinaryText::Utf8)),
            "GUNZIP" => Some(Self::BinaryText(BinaryText::Gunzip)),
            "ABS" => Some(Self::Abs),
            "DIV_NULL" => Some(Self::DivNull),
            "FINITE_OR_NULL" => Some(Self::FiniteOrNull),
            "ARRAY_POSITION" => Some(Self::ArrayPosition),
            "ARRAY_CONTAINS" => Some(Self::ArrayContains),
            "ARRAY_REMOVE" => Some(Self::ArrayRemove),
            "ARRAY_FLATTEN" => Some(Self::ArrayFlatten),
            "ARRAYS_OVERLAP" => Some(Self::ArraysOverlap),
            "ARRAY_SLICE" => Some(Self::ArraySlice),
            "SEQUENCE" => Some(Self::Sequence),
            "BLACKBOX" => Some(Self::Blackbox),
            "MAKE_DATE" => Some(Self::MakeDate),
            "MAKE_TIME" => Some(Self::MakeTime),
            "MAKE_TIMESTAMP" => Some(Self::MakeTimestamp),
            _ => JsonFunction::named(name).map(Self::Json),
        }
    }

    pub fn name(self) -> &'static str {
        match self {
            Self::BinaryText(function) => function.name(),
            Self::Json(function) => function.name(),
            Self::Abs => "ABS",
            Self::DivNull => "DIV_NULL",
            Self::FiniteOrNull => "FINITE_OR_NULL",
            Self::ArrayFlatten => "ARRAY_FLATTEN",
            Self::ArrayPosition => "ARRAY_POSITION",
            Self::ArrayContains => "ARRAY_CONTAINS",
            Self::ArrayRemove => "ARRAY_REMOVE",
            Self::ArraysOverlap => "ARRAYS_OVERLAP",
            Self::ArraySlice => "ARRAY_SLICE",
            Self::Sequence => "SEQUENCE",
            Self::Blackbox => "BLACKBOX",
            Self::MakeDate => "MAKE_DATE",
            Self::MakeTime => "MAKE_TIME",
            Self::MakeTimestamp => "MAKE_TIMESTAMP",
        }
    }

    pub fn key(self) -> &'static str {
        match self {
            Self::BinaryText(function) => function.key(),
            Self::Json(function) => function.key(),
            Self::Abs => ABS_KEY,
            Self::DivNull => DIV_NULL_KEY,
            Self::FiniteOrNull => FINITE_OR_NULL_KEY,
            Self::ArrayFlatten => ARRAY_FLATTEN_KEY,
            Self::ArrayPosition => ARRAY_POSITION_KEY,
            Self::ArrayContains => ARRAY_CONTAINS_KEY,
            Self::ArrayRemove => ARRAY_REMOVE_KEY,
            Self::ArraysOverlap => ARRAYS_OVERLAP_KEY,
            Self::ArraySlice => ARRAY_SLICE_KEY,
            Self::Sequence => SEQUENCE_KEY,
            Self::Blackbox => BLACKBOX_KEY,
            Self::MakeDate => MAKE_DATE_KEY,
            Self::MakeTime => MAKE_TIME_KEY,
            Self::MakeTimestamp => MAKE_TIMESTAMP_KEY,
        }
    }

    pub fn registry(self) -> &'static str {
        match self {
            Self::Json(function) => function.registry(),
            _ => "feldera-s1-builtins",
        }
    }

    pub fn operator(self) -> OperatorObject {
        OperatorObject::Builtin {
            registry: self.registry().into(),
            registry_version: "1".into(),
            key: self.key().into(),
        }
    }

    pub fn matches(self, operator: &OperatorObject) -> bool {
        matches!(operator, OperatorObject::Builtin { registry, registry_version, key }
            if registry == self.registry() && registry_version == "1" && key == self.key())
    }

    /// These functions validate a search value against an array element.
    pub fn searches_array(self) -> bool {
        matches!(
            self,
            Self::ArrayRemove | Self::ArrayContains | Self::ArrayPosition
        )
    }

    pub fn arity(self) -> usize {
        match self {
            Self::Json(JsonFunction::VariantNull) => 0,
            Self::Json(JsonFunction::Merge)
            | Self::ArrayRemove
            | Self::ArrayPosition
            | Self::ArrayContains
            | Self::ArraysOverlap
            | Self::Sequence
            | Self::DivNull => 2,
            Self::Abs
            | Self::ArrayFlatten
            | Self::Blackbox
            | Self::Json(_)
            | Self::BinaryText(_)
            | Self::FiniteOrNull => 1,
            Self::ArraySlice | Self::MakeDate | Self::MakeTime => 3,
            Self::MakeTimestamp => 6,
        }
    }

    pub fn result(
        self,
        types: &TypeTable,
        arguments: impl AsRef<[TypeId]>,
    ) -> Option<FunctionResult> {
        use crate::types::{Precision, SqlType, TimeZone, TypeKind};
        let arguments = arguments.as_ref();
        if arguments.len() != self.arity() {
            return None;
        }
        let known = match self {
            Self::BinaryText(function) => {
                function.result(types.types.get(arguments[0].0 as usize)?)
            }
            Self::Json(function) => return function.result(types, arguments),
            Self::ArrayFlatten => {
                let outer = types.types.get(arguments[0].0 as usize)?;
                if matches!(outer.kind, TypeKind::Null {}) {
                    return Some(FunctionResult::Array {
                        element: outer.clone(),
                        nullable: true,
                    });
                }
                let TypeKind::Array { element, .. } = outer.kind else {
                    return None;
                };
                let inner = types.types.get(element.0 as usize)?;
                let TypeKind::Array { element, .. } = inner.kind else {
                    return None;
                };
                return Some(FunctionResult::Array {
                    element: types.types.get(element.0 as usize)?.clone(),
                    nullable: outer.nullable || inner.nullable,
                });
            }
            Self::ArrayRemove | Self::ArrayContains | Self::ArrayPosition => {
                let array = types.types.get(arguments[0].0 as usize)?;
                let TypeKind::Array { element, .. } = array.kind else {
                    return None;
                };
                let element = types.types.get(element.0 as usize)?;
                let key = types.types.get(arguments[1].0 as usize)?;
                let numeric = |kind: &TypeKind| {
                    kind.decimal_dimensions().is_some() || matches!(kind, TypeKind::Float { .. })
                };
                if key.kind != element.kind
                    && !(self != Self::ArrayRemove
                        && common_array_component(types, &element.kind, &key.kind).is_some())
                    && !matches!(key.kind, TypeKind::Null {})
                    && !matches!(element.kind, TypeKind::Null {})
                    && !(numeric(&key.kind) && numeric(&element.kind))
                    && !matches!(
                        (&key.kind, &element.kind),
                        (TypeKind::Character { .. }, TypeKind::Character { .. })
                            | (TypeKind::Binary { .. }, TypeKind::Binary { .. })
                    )
                {
                    return None;
                }
                let nullable = array.nullable || key.nullable;
                return Some(match self {
                    Self::ArrayPosition => FunctionResult::Known(SqlType::signed_integer(
                        crate::types::IntegerWidth::I64,
                        nullable,
                    )),
                    Self::ArrayContains => FunctionResult::Known(SqlType {
                        kind: TypeKind::Boolean {},
                        nullable,
                        origin: Origin::Absent {},
                    }),
                    _ => FunctionResult::Array {
                        element: element.clone(),
                        nullable: array.nullable,
                    },
                });
            }
            Self::ArraysOverlap => arrays_overlap::result(types, arguments.try_into().ok()?),
            Self::ArraySlice => array_slice_result(types, arguments.try_into().ok()?),
            Self::Sequence => {
                let mut nullable = false;
                for id in arguments {
                    let input = types.types.get(id.0 as usize)?;
                    if !matches!(
                        input.kind,
                        TypeKind::Integer { signed: true, .. } | TypeKind::Null {}
                    ) {
                        return None;
                    }
                    nullable |= input.nullable;
                }
                return Some(FunctionResult::Array {
                    element: SqlType::signed_integer(crate::types::IntegerWidth::I32, false),
                    nullable,
                });
            }
            Self::FiniteOrNull => {
                let operand = types.types.get(arguments[0].0 as usize)?;
                matches!(
                    operand.kind,
                    TypeKind::Float {
                        flavor: crate::types::FloatFlavor::Real | crate::types::FloatFlavor::Double
                    }
                )
                .then(|| SqlType {
                    nullable: true,
                    ..operand.clone()
                })
            }
            Self::DivNull => {
                let left = types.types.get(arguments[0].0 as usize)?;
                let right = types.types.get(arguments[1].0 as usize)?;
                Some(SqlType {
                    kind: left.kind.quotient(&right.kind)?,
                    nullable: true,
                    origin: Origin::Absent {},
                })
            }
            Self::Abs => {
                let operand = types.types.get(arguments[0].0 as usize)?;
                matches!(
                    operand.kind,
                    TypeKind::Integer { .. }
                        | TypeKind::Decimal { .. }
                        | TypeKind::Float {
                            flavor: crate::types::FloatFlavor::Real
                                | crate::types::FloatFlavor::Double
                        }
                )
                .then(|| operand.clone())
            }
            Self::Blackbox => types.types.get(arguments[0].0 as usize).cloned(),
            Self::MakeDate | Self::MakeTime | Self::MakeTimestamp => {
                for (index, id) in arguments.iter().enumerate() {
                    let kind = &types.types.get(id.0 as usize)?.kind;
                    let seconds = self != Self::MakeDate && index + 1 == arguments.len();
                    if !(matches!(kind, TypeKind::Integer { .. } | TypeKind::Null {})
                        || seconds
                            && matches!(kind, TypeKind::Decimal { .. } | TypeKind::Float { .. }))
                    {
                        return None;
                    }
                }
                // Out-of-range fields return NULL even when every input is required.
                let kind = match self {
                    Self::MakeTime => TypeKind::Time {
                        precision: Precision::Specified(0),
                        zone: TimeZone::None,
                    },
                    Self::MakeTimestamp => TypeKind::Timestamp {
                        precision: Precision::Specified(6),
                        zone: TimeZone::None,
                    },
                    _ => TypeKind::Date {},
                };
                Some(SqlType {
                    kind,
                    nullable: true,
                    origin: Origin::Absent {},
                })
            }
        };
        known.map(FunctionResult::Known)
    }
}

/// An array read can return NULL for a missing index or element.
pub fn array_item_result(
    types: &TypeTable,
    array: TypeId,
    index: TypeId,
) -> Option<crate::types::SqlType> {
    use crate::types::TypeKind;
    if !matches!(
        types.types.get(index.0 as usize)?.kind,
        TypeKind::Integer { signed: true, .. } | TypeKind::Null {}
    ) {
        return None;
    }
    nullable_array_element(types, array)
}

/// Array access and scalar array functions return a nullable element.
pub fn nullable_array_element(types: &TypeTable, array: TypeId) -> Option<crate::types::SqlType> {
    use crate::types::{SqlType, TypeKind};
    let TypeKind::Array { element, .. } = types.types.get(array.0 as usize)?.kind else {
        return None;
    };
    let element = types.types.get(element.0 as usize)?;
    // Calcite applies a separate field-nullability rule to structured elements.
    if matches!(element.kind, TypeKind::Row { .. }) {
        return None;
    }
    Some(SqlType {
        nullable: true,
        ..element.clone()
    })
}

/// Feldera's three-argument ARRAY_SLICE retains the input element type.
pub fn array_slice_result(
    types: &TypeTable,
    [array, start, length]: [TypeId; 3],
) -> Option<crate::types::SqlType> {
    use crate::types::TypeKind;
    let array = types.types.get(array.0 as usize)?;
    if !matches!(array.kind, TypeKind::Array { .. }) {
        return None;
    }
    let mut result = array.clone();
    for index in [start, length] {
        let ty = types.types.get(index.0 as usize)?;
        if !matches!(
            ty.kind,
            TypeKind::Integer { signed: true, .. } | TypeKind::Null {}
        ) {
            return None;
        }
        result.nullable |= ty.nullable;
    }
    Some(result)
}

impl OperatorObject {
    pub fn array_slice() -> Self {
        RuntimeFunction::ArraySlice.operator()
    }

    pub fn empty_array() -> Self {
        Self::Builtin {
            registry: "calcite-s1-fixture".into(),
            registry_version: "1".into(),
            key: "SqlLibraryOperators.ARRAY".into(),
        }
    }

    pub fn array_constructor() -> Self {
        Self::Builtin {
            registry: "calcite-s1-fixture".into(),
            registry_version: "1".into(),
            key: ARRAY_CONSTRUCTOR_KEY.into(),
        }
    }

    pub fn split() -> Self {
        Self::Builtin {
            registry: "calcite-s1-fixture".into(),
            registry_version: "1".into(),
            key: SPLIT_KEY.into(),
        }
    }

    pub fn non_bmp_literal() -> Self {
        Self::Builtin {
            registry: INTERNAL_REGISTRY.into(),
            registry_version: "1".into(),
            key: NON_BMP_LITERAL_KEY.into(),
        }
    }

    pub(crate) fn validate(&self, types: &TypeTable, path: &str) -> Result<(), ValidationError> {
        let invalid = |message| ValidationError {
            path: path.into(),
            message,
        };
        match self {
            Self::SumZero {} => {}
            Self::Builtin {
                registry,
                registry_version,
                key,
            } => {
                if registry.is_empty() || registry_version.is_empty() || key.is_empty() {
                    return Err(invalid("builtin identity must be nonempty"));
                }
            }
            Self::TypeConstructor {
                name,
                declared_type,
            } => {
                types.reference(*declared_type, path)?;
                name.validate(types, path)?;
            }
            Self::RowConstructor { name, .. } => {
                if name.is_empty() {
                    return Err(invalid("row constructor name must be nonempty"));
                }
            }
            Self::AggregateFunction {
                name,
                return_type,
                parameters,
                ..
            } => {
                name.validate(types, path)?;
                if name.names.len() != 1 {
                    return Err(invalid("aggregate requires a simple name"));
                }
                types.reference(*return_type, path)?;
                for parameter in parameters {
                    if parameter.name.is_empty() {
                        return Err(invalid("empty aggregate parameter name"));
                    }
                    types.reference(parameter.ty, path)?;
                }
            }
            Self::Function {
                name,
                return_type,
                parameters,
                origin,
                diagnostic,
                body,
                ..
            } => {
                if name.is_empty() {
                    return Err(invalid("function name must be nonempty"));
                }
                types.reference(*return_type, path)?;
                types.origin(origin, &format!("{path}.origin"))?;
                types.origin(&diagnostic.origin, &format!("{path}.diagnostic.origin"))?;
                for parameter in parameters {
                    if parameter.name.is_empty() {
                        return Err(invalid("function parameter name must be nonempty"));
                    }
                    types.reference(parameter.ty, path)?;
                }
                if let FunctionBody::Sql {
                    source: FunctionSource::Captured { source },
                    ..
                }
                | FunctionBody::ObjectSql {
                    source: FunctionSource::Captured { source },
                    ..
                } = body
                    && source.0 as usize >= types.sources.len()
                {
                    return Err(invalid("function body source is outside its arena"));
                }
            }
        }
        Ok(())
    }
}

impl QualifiedName {
    pub(crate) fn validate(&self, types: &TypeTable, path: &str) -> Result<(), ValidationError> {
        let name = self;
        let invalid = |message| ValidationError {
            path: path.into(),
            message,
        };
        if name.names.is_empty() || name.names.iter().any(String::is_empty) {
            return Err(invalid("constructor name must have nonempty components"));
        }
        types.origin(
            &name.position.origin,
            &format!("{path}.name.position.origin"),
        )?;
        if let ComponentPositions::Present { positions } = &name.components {
            if positions.len() != name.names.len() {
                return Err(invalid(
                    "constructor component positions differ from name arity",
                ));
            }
            for (index, position) in positions.iter().enumerate() {
                types.origin(
                    &position.origin,
                    &format!("{path}.name.components[{index}].origin"),
                )?;
            }
        }
        Ok(())
    }
}
