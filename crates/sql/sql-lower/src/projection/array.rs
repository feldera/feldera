//! A projected ARRAY holds a fresh element type and converts its required
//! elements to that type when another element makes the array's elements nullable.

mod argument;
pub(super) use argument::ArrayArgument;

use super::{computed::Operand, interval_count::cast, literal::ProjectedLiteral};
use crate::{
    closure::ExpressionInputs,
    source_table::{expression_range, ColumnLayout, Ids},
    view::reference,
    Error,
};
use feldera_sql_rel_model::{
    expression_objects::ObjectKind,
    expressions::ExprId,
    operators::OperatorObject,
    program::Program,
    types::{Cardinality, TypeKind},
    TypeId, TypeTable,
};
use serde_json::Value;

/// Both operands must have the same array depth. A nested element can be
/// widened or made nullable when the enclosing constructor combines its inputs.
pub(super) fn can_cast_array(types: &TypeTable, mut source: TypeId, mut target: TypeId) -> bool {
    for _ in 0..feldera_sql_rel_model::ValidationLimits::default().depth {
        let src = &types.types[source.0 as usize];
        let dst = &types.types[target.0 as usize];
        if src.nullable && !dst.nullable {
            return false;
        }
        match (&src.kind, &dst.kind) {
            (
                TypeKind::Array {
                    element: a,
                    cardinality: ac,
                },
                TypeKind::Array {
                    element: b,
                    cardinality: bc,
                },
            ) if ac == bc => {
                source = *a;
                target = *b;
            }
            _ => {
                return src.kind == dst.kind
                    || matches!(src.kind, TypeKind::Null {})
                    || src.kind.supports_column_cast_to(&dst.kind);
            }
        }
    }
    false
}

/// A collection cast can widen nullability inside a nested record without
/// changing its field names, collection bounds or scalar representations.
pub(super) fn widens_collection_nullability(
    types: &TypeTable,
    source: TypeId,
    target: TypeId,
) -> bool {
    let mut pending = vec![(source, target)];
    let mut seen = std::collections::HashSet::new();
    while let Some((a, b)) = pending.pop() {
        if a == b || !seen.insert((a, b)) {
            continue;
        }
        let from = &types.types[a.0 as usize];
        let to = &types.types[b.0 as usize];
        if from.nullable && !to.nullable {
            return false;
        }
        match (&from.kind, &to.kind) {
            (
                TypeKind::Array {
                    element: a,
                    cardinality: ca,
                },
                TypeKind::Array {
                    element: b,
                    cardinality: cb,
                },
            ) if ca == cb => pending.push((*a, *b)),
            (TypeKind::Map { key: a, value: x }, TypeKind::Map { key: b, value: y }) => {
                pending.extend([(*a, *b), (*x, *y)])
            }
            (
                TypeKind::Row {
                    struct_kind: a,
                    fields: left,
                },
                TypeKind::Row {
                    struct_kind: b,
                    fields: right,
                },
            ) if a == b && left.len() == right.len() => {
                for (left, right) in left.iter().zip(right) {
                    if left.name != right.name {
                        return false;
                    }
                    pending.push((left.ty, right.ty));
                }
            }
            (a, b) if a == b => (),
            _ => return false,
        }
    }
    true
}

pub(crate) struct ArrayConstructor {
    layout: ColumnLayout,
    elements: Vec<(Operand, bool)>,
    position: Value,
    pub(super) digest: String,
}

impl ArrayConstructor {
    pub(super) fn resolve(program: &Program, id: ExprId) -> Result<Self, Error> {
        let mut limits = feldera_sql_rel_model::ValidationLimits::default();
        Self::resolve_child(program, id, &mut limits.references, limits.depth)
    }

    pub(super) fn resolve_child(
        program: &Program,
        id: ExprId,
        budget: &mut usize,
        depth: usize,
    ) -> Result<Self, Error> {
        let child_depth = depth
            .checked_sub(1)
            .ok_or_else(|| Error("array constructor exceeds expression depth limit".into()))?;
        *budget = budget
            .checked_sub(1)
            .ok_or_else(|| Error("array constructor exceeds expression reference limit".into()))?;
        let expr = &program.expressions.expressions[id.0 as usize];
        let ObjectKind::Call {
            operator,
            arguments: args,
        } = &expr.kind
        else {
            return Err(Error("expected an ARRAY constructor".into()));
        };
        let operator = &program.expressions.operators[operator.0 as usize];
        if program.expressions.operator_objects[operator.object.0 as usize]
            != OperatorObject::array_constructor()
        {
            return Err(Error("unsupported array projection call".into()));
        }
        let result = expr.ty;
        let types = &program.table.type_table;
        let result_type = &types.types[result.0 as usize];
        let TypeKind::Array {
            element,
            cardinality: Cardinality::Unbounded,
        } = result_type.kind
        else {
            return Err(Error("ARRAY constructor requires an array result".into()));
        };
        if result_type.nullable {
            return Err(Error("ARRAY constructor requires a non-null result".into()));
        }
        let element_type = &types.types[element.0 as usize];
        let mut elements = Vec::with_capacity(args.len());
        let mut digests = Vec::with_capacity(args.len());

        for id in args {
            let expr = &program.expressions.expressions[id.0 as usize];
            let ty = &types.types[expr.ty.0 as usize];
            let bare_null = matches!(ty.kind, TypeKind::Null {}) && element_type.nullable;
            let nested_cast = matches!(ty.kind, TypeKind::Array { .. })
                && can_cast_array(types, expr.ty, element);
            if (ty.kind != element_type.kind && !bare_null && !nested_cast)
                || (ty.nullable && !element_type.nullable)
            {
                return Err(Error(
                    "ARRAY element differs from the inferred common type".into(),
                ));
            }
            let cell = if matches!(expr.kind, ObjectKind::Literal { .. }) {
                Operand::Literal(Box::new(ProjectedLiteral::resolve(program, *id)?))
            } else {
                Operand::resolve(program, *id, budget, child_depth)?
            };
            digests.push(cell.digest());
            elements.push((
                cell,
                ty.kind != element_type.kind || ty.nullable != element_type.nullable,
            ));
        }
        let layout = types
            .column_type(result)
            .ok_or_else(|| Error("unsupported ARRAY type".into()))?;
        Ok(Self {
            layout: ColumnLayout::lower(&layout)?,
            elements,
            position: expression_range(&expr.position),
            digest: format!("ARRAY({})", digests.join(", ")),
        })
    }

    pub(super) fn sql(
        &self,
        column: &dyn Fn(usize, u8) -> Result<String, Error>,
    ) -> Result<String, Error> {
        let values = self
            .elements
            .iter()
            .map(|(cell, _)| match cell {
                Operand::Literal(lit) if lit.has_wrapper() => Ok(lit.sql()),
                _ => cell.sql(&column, 0),
            })
            .collect::<Result<Vec<_>, _>>()?;
        Ok(format!("ARRAY[{}]", values.join(", ")))
    }

    pub(super) fn empty(&self, ids: &mut Ids) -> Value {
        let mut array = ids.node("DBSPArrayExpression", &self.position);
        array["type"] = self.layout.node(ids);
        array["data"] = serde_json::json!([]);
        array
    }

    pub(super) fn lower(
        &self,
        ids: &mut Ids,
        row: &mut dyn ExpressionInputs,
    ) -> Result<Value, Error> {
        let ty = self.layout.node(ids);
        let element = reference(&ty["typeArgs"][0])?;
        let mut data = Vec::with_capacity(self.elements.len());
        for (cell, needs_cast) in &self.elements {
            let literal = cell.lower(ids, row)?;
            data.push(if *needs_cast {
                cast(ids, &self.position, literal, element.clone())
            } else {
                literal
            });
        }
        let mut array = ids.node("DBSPArrayExpression", &self.position);
        array["type"] = ty;
        array["data"] = data.into();
        Ok(array)
    }
}

pub(super) enum CollectionLengthArgument {
    Map(Operand),
    Array(ArrayArgument),
    UntypedNull,
}

impl CollectionLengthArgument {
    pub(super) fn digest(&self) -> String {
        match self {
            Self::UntypedNull => "null:NULL".into(),
            Self::Map(operand) => operand.digest(),
            Self::Array(array) => array.digest(),
        }
    }

    pub(super) fn sql(
        &self,
        column: &impl Fn(usize, u8) -> Result<String, Error>,
    ) -> Result<String, Error> {
        match self {
            Self::UntypedNull => Ok("NULL".into()),
            Self::Map(operand) => operand.sql(column, 0),
            Self::Array(array) => array.sql(&|index| column(index, 0)),
        }
    }

    pub(super) fn lower(
        &self,
        ids: &mut Ids,
        row: &mut dyn ExpressionInputs,
    ) -> Result<Value, Error> {
        match self {
            Self::Map(operand) => return operand.lower(ids, row),
            Self::Array(array) => return array.lower(ids, row, true),
            Self::UntypedNull => {}
        }
        // nullLiteralToNullArray supplies the runtime overload with a nullable NULL ARRAY.
        let element = ids.singleton(feldera_sql_ir::TypeKind::Null, "NULL", true);
        let mut ty = ids.generated("DBSPTypeArray");
        ty["typeArgs"] = vec![element].into();
        ty["code"] = "ARRAY".into();
        ty["name"] = "Array".into();
        ty["mayBeNull"] = true.into();
        let mut null = ids.generated("DBSPArrayExpression");
        null["type"] = ty;
        Ok(null)
    }
}

/// Calcite types the zero-argument ARRAY function as UNKNOWN ARRAY. Its CAST
/// supplies the concrete element type that the runtime uses for the empty vector.
pub(crate) struct EmptyArrayCast {
    layout: ColumnLayout,
    source_position: Value,
    cast_position: Value,
    pub(super) digest: String,
    pub(super) sql: String,
}

impl EmptyArrayCast {
    pub(super) fn resolve(program: &Program, id: ExprId) -> Result<Option<Self>, Error> {
        use crate::values::type_name::{format_type, Spelling};
        let graph = &program.expressions;
        let expr = &graph.expressions[id.0 as usize];
        let ObjectKind::Call {
            operator,
            arguments,
        } = &expr.kind
        else {
            return Ok(None);
        };
        let builtin = |op: feldera_sql_rel_model::expressions::OperatorId| {
            &graph.operator_objects[graph.operators[op.0 as usize].object.0 as usize]
        };
        if !matches!(builtin(*operator),OperatorObject::Builtin {registry,registry_version,key} if registry=="calcite-s1-fixture" && registry_version=="1" && key=="SqlStdOperatorTable.CAST")
        {
            return Ok(None);
        }
        let [child] = arguments.as_slice() else {
            return Err(Error("expected one CAST operand".into()));
        };
        let child = &graph.expressions[child.0 as usize];
        if !matches!(&child.kind,ObjectKind::Call {operator,arguments} if builtin(*operator)==&OperatorObject::empty_array() && arguments.is_empty())
        {
            return Ok(None);
        }
        let types = &program.table.type_table;
        let input = &types.types[child.ty.0 as usize];
        let result = &types.types[expr.ty.0 as usize];
        if input.nullable
            || !matches!(input.kind,TypeKind::Array{element,cardinality:Cardinality::Unbounded} if matches!(types.types[element.0 as usize].kind,TypeKind::Unknown{}) && !types.types[element.0 as usize].nullable)
            || result.nullable
            || !matches!(
                result.kind,
                TypeKind::Array {
                    cardinality: Cardinality::Unbounded,
                    ..
                }
            )
        {
            return Err(Error("invalid types for a cast of ARRAY()".into()));
        }
        let column = types
            .column_type(expr.ty)
            .ok_or_else(|| Error("unsupported empty array element type".into()))?;
        Ok(Some(Self {
            layout: ColumnLayout::lower(&column)?,
            source_position: expression_range(&child.position),
            cast_position: expression_range(&expr.position),
            digest: format!(
                "CAST(ARRAY()):{} NOT NULL",
                format_type(types, expr.ty, Spelling::LiteralDigest)?
            ),
            sql: format!(
                "CAST(ARRAY() AS {})",
                format_type(types, expr.ty, Spelling::CastSql)?
            ),
        }))
    }
    pub(super) fn lower(&self, ids: &mut Ids) -> Value {
        let element = ids.singleton(feldera_sql_ir::TypeKind::Any, "ANY", false);
        let mut array_type = ids.generated("DBSPTypeArray");
        array_type["typeArgs"] = vec![element].into();
        array_type["code"] = "ARRAY".into();
        array_type["name"] = "Array".into();
        array_type["mayBeNull"] = false.into();
        let mut empty = ids.node("DBSPArrayExpression", &self.source_position);
        empty["type"] = array_type;
        empty["data"] = serde_json::json!([]);
        let target = self.layout.node(ids);
        cast(ids, &self.cast_position, empty, target)
    }
}
