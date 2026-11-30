//! Type and render scalar literal ARRAY constructors before folding their consumers.

pub(super) mod empty_cast;
mod item;
mod nested;
pub(super) mod reduction;
pub(super) mod sort;
pub(super) use item::{bind as item, fold_index, prevents_fold as item_prevents_fold, subscript};
pub(super) use reduction::{bind as reduction, can_fold_null};
mod transform;
pub(super) use transform::{bind as transform, result_type as transform_result_type};

use super::{
    ConstantOperand, graph,
    literal::Cell,
    literal_type::widen,
    source::{DeclarationTokens, SqlDisplay},
};
use crate::{Expr, Failure, unsupported};
use feldera_sql_rel_model::{
    TypeId, TypeTable,
    expression_objects::{ObjectKind, ObjectPosition},
    expressions::ExprId,
    literals::{DecimalRounding, LiteralValue},
    operators::{OperatorObject, RuntimeFunction},
    program::Program,
    relation_metadata::Coordinates,
    source::Origin,
    types::{Cardinality, Precision, SqlType, TypeKind},
};
use sqlparser_064::ast::Array;

/// SELECT infers bare NULL operands from the constructor. UNNEST validates
/// the collection before a row type is available for that inference.
#[derive(Clone, Copy, PartialEq, Eq)]
pub(super) enum Context {
    Projection,
    NestedProjection,
    /// Map membership propagates inferred key and element types into both operands.
    MapLookup,
    Unnest,
}

impl Context {
    pub(super) fn nested(self) -> Self {
        match self {
            Self::Projection | Self::NestedProjection => Self::NestedProjection,
            Self::Unnest | Self::MapLookup => self,
        }
    }
}

pub(super) struct LiteralArray {
    context: Context,
    reduce_nulls: bool,
    cells: Vec<Cell>,
    element: SqlType,
}

impl LiteralArray {
    pub(super) fn parse(array: &Array) -> Result<Self, Failure> {
        Self::parse_in(array, Context::Projection, false)
    }

    pub(super) fn parse_in(array: &Array, context: Context, fold: bool) -> Result<Self, Failure> {
        if array.elem.is_empty() {
            return Err(unsupported("empty ARRAY requires an inferred element type"));
        }
        let cells = array
            .elem
            .iter()
            .map(Cell::with_integer_width_cast)
            .collect::<Result<Vec<_>, _>>()?;
        let mut element = SqlType {
            kind: TypeKind::Null {},
            nullable: false,
            origin: Origin::Absent {},
        };
        for cell in &cells {
            if cell.needs_non_bmp_wrapper() {
                return Err(unsupported(
                    "ARRAY element requires a runtime character conversion",
                ));
            }
            widen(&mut element.kind, &cell.kind)?;
            element.nullable |= matches!(cell.value, LiteralValue::Null {});
        }
        let reduce_nulls = fold && can_fold_elements(&element.kind);
        Ok(Self {
            cells,
            element,
            context,
            reduce_nulls,
        })
    }

    // An INSERT prints the unvalidated VALUES text. Its assignment path currently
    // supports constructors whose scalar elements already have a common type.
    pub(super) fn for_insert(array: &Array) -> Result<Self, Failure> {
        let array = Self::parse(array)?;
        if array.element.nullable || array.cells.iter().any(|c| c.kind != array.element.kind) {
            return Err(unsupported("INSERT ARRAY elements require coercion"));
        }
        Ok(array)
    }

    fn render(&self, quoted: bool, validated: bool) -> Result<String, Failure> {
        let mut fields = Vec::with_capacity(self.cells.len());
        for cell in &self.cells {
            let text = if validated && let LiteralValue::Uuid { bytes } = &cell.value {
                format!(
                    "UUID '{}'",
                    feldera_sql_rel_model::literals::uuid_to_text(*bytes)
                )
            } else {
                cell.text.render(quoted).into_owned()
            };
            // Calcite infers an untyped NULL operand from the first operand
            // before converting the array to its least restrictive element type.
            let source = if matches!(self.context, Context::Projection | Context::MapLookup)
                && matches!(cell.kind, TypeKind::Null {})
            {
                &self.cells[0].kind
            } else {
                &cell.kind
            };
            let cast = validated
                && (source != &self.element.kind
                    || self.element.nullable != matches!(cell.value, LiteralValue::Null {}));
            fields.push(if cast {
                format!("CAST({text} AS {})", cast_type(&self.element.kind, quoted)?)
            } else {
                text
            });
        }
        let sql = format!("ARRAY[{}]", fields.join(", "));
        Ok(if quoted { sql } else { format!("({sql})") })
    }

    pub(super) fn insert_sql(&self, quoted: bool) -> String {
        self.render(quoted, false)
            .expect("unvalidated ARRAY text uses only the source literals")
    }

    fn typed_elements(
        &self,
        types: &mut TypeTable,
    ) -> Result<(TypeId, Vec<(TypeId, LiteralValue)>), Failure> {
        let element = graph::insert_type(types, self.element.clone());
        let ty = graph::insert_type(
            types,
            SqlType {
                nullable: false,
                origin: Origin::Absent {},
                kind: TypeKind::Array {
                    element,
                    cardinality: Cardinality::Unbounded,
                },
            },
        );
        let mut arguments = Vec::with_capacity(self.cells.len());
        for cell in &self.cells {
            let nullable = matches!(cell.value, LiteralValue::Null {});
            let literal_type = graph::insert_type(
                types,
                SqlType {
                    nullable,
                    kind: if self.context == Context::Unnest
                        && !self.reduce_nulls
                        && matches!(cell.kind, TypeKind::Null {})
                    {
                        TypeKind::Null {}
                    } else {
                        self.element.kind.clone()
                    },
                    origin: Origin::Absent {},
                },
            );
            let value = element_value(&self.element.kind, &cell.value)?;
            arguments.push((literal_type, value));
        }
        Ok((ty, arguments))
    }

    pub(super) fn table_operand(
        &self,
        types: &mut TypeTable,
        position: Coordinates,
    ) -> Result<(graph::TableOperand, String, String), Failure> {
        let (ty, elements) = self.typed_elements(types)?;
        Ok((
            Self::project_elements(ty, elements, ObjectPosition::user(position)).into(),
            self.render(true, true)?,
            self.render(false, true)?,
        ))
    }

    fn project_elements(
        ty: TypeId,
        elements: Vec<(TypeId, LiteralValue)>,
        position: ObjectPosition,
    ) -> graph::ProjectValue {
        let arguments = elements
            .into_iter()
            .map(|(ty, value)| {
                graph::TableOperand::Computed(Box::new(graph::ProjectValue::Literal { ty, value }))
            })
            .collect();
        graph::ProjectValue::Call {
            registry: crate::frel::CALCITE,
            key: feldera_sql_rel_model::operators::ARRAY_CONSTRUCTOR_KEY,
            arguments,
            ty,
            position,
        }
    }

    pub(super) fn emit(
        &self,
        program: &mut Program,
        position: ObjectPosition,
    ) -> Result<(ExprId, TypeId), Failure> {
        let (ty, elements) = self.typed_elements(&mut program.table.type_table)?;
        let arguments = elements
            .into_iter()
            .map(|(ty, value)| graph::append_literal(program, ty, value))
            .collect();
        let root = graph::append_constant_call(
            program,
            OperatorObject::array_constructor(),
            arguments,
            ty,
            position,
        );
        Ok((root, ty))
    }

    pub(super) fn projection(
        &self,
        program: &mut Program,
        tokens: &DeclarationTokens<'_>,
        expr: &Expr,
        enclosing: usize,
        fold: bool,
    ) -> Result<ConstantOperand, Failure> {
        let mut display = SqlDisplay::atom(self.render(true, true)?);
        display.diagnostic = self.render(false, true)?;
        let position = ObjectPosition::user(tokens.scalar_array_position(expr, enclosing)?);
        let (root, ty) = self.emit(program, position)?;
        Ok(ConstantOperand {
            root,
            ty,
            folded: false,
            // The validator casts non-null UUIDs to the nullable element type.
            // Reducing this cast changes the ARRAY Rex digest.
            reduction_changed: (self.context == Context::Unnest
                && self.reduce_nulls
                && !matches!(self.element.kind, TypeKind::Null {})
                && self
                    .cells
                    .iter()
                    .any(|c| matches!(c.kind, TypeKind::Null {})))
                || fold
                    && self.element.nullable
                    && matches!(self.element.kind, TypeKind::Uuid {})
                    && self
                        .cells
                        .iter()
                        .any(|c| matches!(c.value, LiteralValue::Uuid { .. })),
            display,
        })
    }
}

/// The executor widens a non-null folded scalar with a positionless CAST.
fn finish_read(
    program: &mut Program,
    checkpoint: graph::ExpressionCheckpoint,
    result: SqlType,
    value: Option<LiteralValue>,
    key: &str,
    args: Vec<ExprId>,
    position: Coordinates,
) -> (ExprId, TypeId, bool) {
    let ty = graph::insert_type(&mut program.table.type_table, result.clone());
    let (root, folded) = if let Some(value) = value {
        checkpoint.restore(program);
        if matches!(value, LiteralValue::Null {}) {
            (graph::append_literal(program, ty, value), true)
        } else {
            let required = graph::insert_type(
                &mut program.table.type_table,
                SqlType {
                    nullable: false,
                    ..result
                },
            );
            let literal = graph::append_literal(program, required, value);
            (
                graph::append_calcite_call(
                    program,
                    "SqlStdOperatorTable.CAST",
                    vec![literal],
                    ty,
                    ObjectPosition::Absent {},
                ),
                false,
            )
        }
    } else {
        let position = ObjectPosition::user(position);
        let mut item = graph::append_calcite_call(program, key, args, ty, position.clone());
        if matches!(result.kind, TypeKind::Decimal { .. }) {
            item = graph::append_calcite_call(
                program,
                "SqlStdOperatorTable.CAST",
                vec![item],
                ty,
                position,
            );
        }
        (item, false)
    };
    (root, ty, folded)
}

/// Bind expressions in a homogeneous constructor using the surrounding scalar scope.
pub(super) fn computed(
    program: &mut Program,
    array: &Array,
    position: Coordinates,
    batch: super::ConstantFolding<'_>,
    context: Context,
    mut operand: impl FnMut(&mut Program, usize, &Expr) -> Result<ConstantOperand, Failure>,
) -> Result<ConstantOperand, Failure> {
    let mut elements = array
        .elem
        .iter()
        .enumerate()
        .map(|(index, expr)| operand(program, index, expr))
        .collect::<Result<Vec<_>, _>>()?;
    let first = elements
        .first()
        .ok_or_else(|| unsupported("empty ARRAY requires an inferred element type"))?;
    let first = first.ty;
    let types = &mut program.table.type_table;
    let coerce_elements = elements.iter().any(|arg| {
        matches!(
            types.types[arg.ty.0 as usize].kind,
            TypeKind::Array { .. } | TypeKind::Null {}
        )
    });
    let mut element = first;
    for arg in &elements[1..] {
        if coerce_elements {
            element = super::literal_type::common_type(types, element, arg.ty)?;
        } else {
            let mut ty = types.types[element.0 as usize].clone();
            let other = &types.types[arg.ty.0 as usize];
            if ty.kind != other.kind {
                return Err(unsupported("computed ARRAY elements require a common type"));
            }
            ty.nullable |= other.nullable;
            element = graph::insert_type(types, ty);
        }
    }
    let common = types.types[element.0 as usize].clone();
    if coerce_elements {
        for arg in &mut elements {
            if arg.ty != element {
                nested::coerce(program, arg, element, batch, first, context)?;
            }
        }
    }
    let ty = graph::insert_type(
        &mut program.table.type_table,
        SqlType {
            kind: TypeKind::Array {
                element,
                cardinality: Cardinality::Unbounded,
            },
            nullable: false,
            origin: Origin::Absent {},
        },
    );
    let render = |quoted| -> Result<String, Failure> {
        let fields = elements
            .iter()
            .map(|element| {
                let text = if quoted {
                    &element.display.pretty
                } else {
                    &element.display.diagnostic
                };
                let ty = &program.table.type_table.types[element.ty.0 as usize];
                if coerce_elements || ty.nullable == common.nullable {
                    Ok(text.clone())
                } else {
                    Ok(format!(
                        "CAST({text} AS {})",
                        cast_type(&common.kind, quoted)?
                    ))
                }
            })
            .collect::<Result<Vec<_>, Failure>>()?;
        Ok(fields.join(", "))
    };
    let mut display = SqlDisplay::atom(format!("ARRAY[{}]", render(true)?));
    display.diagnostic = format!("(ARRAY[{}])", render(false)?);
    let reduction_changed = elements.iter().any(|element| element.reduction_changed);
    let roots = elements.into_iter().map(|element| element.root).collect();
    let root = graph::append_constant_call(
        program,
        OperatorObject::array_constructor(),
        roots,
        ty,
        ObjectPosition::user(position),
    );
    Ok(ConstantOperand {
        root,
        ty,
        folded: false,
        reduction_changed,
        display,
    })
}

/// Calcite orders NULL before any scalar and compares UUIDs by unsigned bytes.
fn literal_elements(
    program: &Program,
    array: ExprId,
) -> Option<Vec<feldera_sql_rel_model::literals::Literal>> {
    let graph = &program.expressions;
    let (operator, args) = graph.scalar_call(array)?;
    if operator != &OperatorObject::array_constructor() {
        return None;
    }
    args.iter().map(|id| graph.literal(*id).cloned()).collect()
}

fn compare_elements(left: &LiteralValue, right: &LiteralValue) -> Option<std::cmp::Ordering> {
    use std::cmp::Ordering;
    match (left, right) {
        (LiteralValue::Null {}, LiteralValue::Null {}) => Some(Ordering::Equal),
        (LiteralValue::Null {}, _) => Some(Ordering::Less),
        (_, LiteralValue::Null {}) => Some(Ordering::Greater),
        (LiteralValue::Uuid { bytes: a }, LiteralValue::Uuid { bytes: b }) => Some(a.cmp(b)),
        (a, b) => feldera_sql_rel_model::literals::compare_scalars(a, b),
    }
}

pub(super) fn element_value(
    kind: &TypeKind,
    value: &LiteralValue,
) -> Result<LiteralValue, Failure> {
    if let TypeKind::Decimal { scale, .. } = *kind
        && !matches!(value, LiteralValue::Null {})
    {
        let value = value
            .as_exact_decimal()
            .and_then(|n| n.at_sql_scale(scale, DecimalRounding::HalfUp))
            .ok_or_else(|| unsupported("ARRAY element exceeds the common decimal type"))?;
        Ok(LiteralValue::Decimal { value })
    } else {
        Ok(value.clone())
    }
}

pub(super) fn type_sql(types: &TypeTable, ty: TypeId, quoted: bool) -> Result<String, Failure> {
    let kind = &types.types[ty.0 as usize].kind;
    if let TypeKind::Array { element, .. } = kind {
        Ok(format!("{} ARRAY", type_sql(types, *element, quoted)?))
    } else {
        cast_type(kind, quoted)
    }
}

pub(super) fn cast_type(kind: &TypeKind, quoted: bool) -> Result<String, Failure> {
    Ok(match kind {
        TypeKind::Null {} => "NULL".into(),
        TypeKind::Integer {
            width,
            signed: true,
        } => width.signed_sql_name().into(),
        TypeKind::Float { flavor } => flavor.sql_name().into(),
        TypeKind::Boolean {} => "BOOLEAN".into(),
        TypeKind::Date {} => "DATE".into(),
        TypeKind::Uuid {} => "UUID".into(),
        TypeKind::Decimal {
            precision, scale, ..
        } => format!("DECIMAL({precision}, {scale})"),
        TypeKind::Time {
            precision: Precision::Specified(p),
            ..
        } => format!("TIME({p})"),
        TypeKind::Timestamp {
            precision: Precision::Specified(p),
            ..
        } => format!("TIMESTAMP({p})"),
        TypeKind::Character {
            fixed,
            length: Precision::Specified(n),
            metadata,
        } => {
            let name = if *fixed { "CHAR" } else { "VARCHAR" };
            if quoted {
                let charset = metadata
                    .charset()
                    .ok_or_else(|| unsupported("ARRAY character element has no charset"))?;
                format!("{name}({n}) CHARACTER SET `{charset}`")
            } else {
                format!("{name}({n})")
            }
        }
        TypeKind::Binary {
            fixed,
            length: Precision::Specified(n),
        } => {
            let name = if *fixed { "BINARY" } else { "VARBINARY" };
            format!("{name}({n})")
        }
        _ => return Err(unsupported("unsupported ARRAY element coercion")),
    })
}

// Calls with these operand types are excluded by ReduceExpressionsRule.
pub(super) fn can_fold_elements(kind: &TypeKind) -> bool {
    !matches!(
        kind,
        TypeKind::Time { .. }
            | TypeKind::Timestamp { .. }
            | TypeKind::Variant {}
            | TypeKind::Interval { .. }
            | TypeKind::Float { .. }
    )
}

/// The rule compares the whole batch of Rex digests. When any value changes,
/// all reducible collection roots receive the executor's synthesized source position.
pub(super) fn replace_folded_constructors(program: &mut Program, roots: &[ExprId]) {
    // The reducer also visits array constructors inside retained runtime calls.
    let mut candidates = roots.to_vec();
    for root in roots {
        let expr = &program.expressions.expressions[root.0 as usize];
        if let ObjectKind::Call {
            operator,
            arguments,
        } = &expr.kind
        {
            let object = &program.expressions.operator_objects
                [program.expressions.operators[operator.0 as usize].object.0 as usize];
            if RuntimeFunction::ArraySlice.matches(object)
                || RuntimeFunction::ArrayRemove.matches(object)
                || RuntimeFunction::ArrayPosition.matches(object)
                || RuntimeFunction::ArrayContains.matches(object)
                || RuntimeFunction::ArrayFlatten.matches(object)
                || matches!(object, OperatorObject::Builtin { key, .. }
                if key == "SqlStdOperatorTable.CAST"
                    && arguments.first().is_some_and(|arg| {
                        let input = &program.expressions.expressions[arg.0 as usize];
                        let types = &program.table.type_table.types;
                        types[input.ty.0 as usize].kind == types[expr.ty.0 as usize].kind
                    }))
                || matches!(object, OperatorObject::Builtin { key, .. } if key == feldera_sql_rel_model::operators::ITEM_KEY)
            {
                candidates.extend(arguments.first());
            } else if RuntimeFunction::ArraysOverlap.matches(object)
                || matches!(object, OperatorObject::Builtin { key, .. } if key == feldera_sql_rel_model::operators::MapLookup::KEY)
            {
                candidates.extend(arguments);
            }
        }
    }
    let mut constructors = Vec::new();
    for root in candidates {
        constructors.clear();
        if visit_constant_collection(program, root, &mut |id| constructors.push(id)) {
            for id in &constructors {
                program.expressions.expressions[id.0 as usize].position = ObjectPosition::Absent {};
            }
        }
    }
}

pub(super) fn is_constant_collection(program: &Program, id: ExprId) -> bool {
    visit_constant_collection(program, id, &mut |_| {})
}

fn visit_constant_collection(
    program: &Program,
    id: ExprId,
    visit: &mut impl FnMut(ExprId),
) -> bool {
    let graph = &program.expressions;
    let expr = &graph.expressions[id.0 as usize];
    if matches!(expr.kind, ObjectKind::Literal { .. }) {
        return true;
    }
    let types = &program.table.type_table.types;
    let Some((operator, args)) = graph.scalar_call(id) else {
        return false;
    };
    let reducible = match types[expr.ty.0 as usize].kind {
        TypeKind::Array { element, .. } => {
            operator == &OperatorObject::array_constructor()
                && can_fold_elements(&types[element.0 as usize].kind)
        }
        TypeKind::Map { key, value } => {
            matches!(operator, OperatorObject::Builtin { key: name, .. } if name == feldera_sql_rel_model::operators::MAP_CONSTRUCTOR_KEY)
                && [key, value]
                    .iter()
                    .all(|ty| can_fold_elements(&types[ty.0 as usize].kind))
        }
        _ => false,
    };
    if !reducible {
        return false;
    }
    visit(id);
    args.iter()
        .all(|child| visit_constant_collection(program, *child, visit))
}

pub(super) fn unary_argument<'a>(
    name: &str,
    args: &[&'a Expr],
    tokens: &DeclarationTokens,
    position: &Coordinates,
) -> Result<&'a Expr, Failure> {
    match args {
        [arg] => Ok(arg),
        _ => Err(tokens.compilation_error(
            position.clone(),
            format!("Invalid number of arguments to function '{name}'. Was expecting 1 arguments"),
        )),
    }
}
