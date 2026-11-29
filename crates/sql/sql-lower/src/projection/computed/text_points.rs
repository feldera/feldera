//! Calcite renders a point set as IN and expands it to an OR of comparisons.
use crate::{
    closure::ExpressionInputs,
    source_table::{ColumnLayout, Ids},
    values::{scalar::ScalarLiteral, type_name},
    view::reference,
    Error,
};
use feldera_sql_ir::TypeKind as CircuitType;
use feldera_sql_rel_model::{
    expression_objects::ObjectKind,
    expressions::ExprId,
    program::Program,
    search::{SearchBound, UnknownAs},
    types::{SqlType, TypeKind},
};
use serde_json::Value;

pub(super) struct TextPoints {
    field: usize,
    ty: SqlType,
    type_name: String,
    points: Vec<ScalarLiteral>,
}

impl TextPoints {
    pub(super) fn resolve(
        program: &Program,
        column: ExprId,
        bounds: ExprId,
        result: &SqlType,
        depth: usize,
    ) -> Result<Self, Error> {
        let exprs = &program.expressions.expressions;
        let types = &program.table.type_table;
        let input = &exprs[column.0 as usize];
        let argument = &exprs[bounds.0 as usize];
        let ObjectKind::InputRef { object } = input.kind else {
            return Err(Error("expected a character column in SEARCH".into()));
        };
        let ObjectKind::SearchArgument {
            null_as: UnknownAs::Unknown,
            ranges,
        } = &argument.kind
        else {
            return Err(Error(
                "expected a NULL-preserving character point set".into(),
            ));
        };
        let column_type = &types.types[input.ty.0 as usize];
        let ty = &types.types[argument.ty.0 as usize];
        if !matches!(result.kind, TypeKind::Boolean {})
            || result.nullable != column_type.nullable
            || ty.kind != column_type.kind
            || ty.nullable
        {
            return Err(Error("inconsistent character point set types".into()));
        }
        if ranges.len() < 2 || (ranges.len() - 1).ilog2() as usize + 1 > depth {
            return Err(Error(
                "character point set requires two or more points within the expression depth limit"
                    .into(),
            ));
        }
        let points = ranges
            .iter()
            .map(|range| match &range.lower {
                SearchBound::Bounded {
                    closed: true,
                    literal,
                } if range.lower == range.upper => ScalarLiteral::resolve(ty, &literal.value),
                _ => Err(Error("expected a character point in SEARCH".into())),
            })
            .collect::<Result<_, _>>()?;
        Ok(Self {
            field: program.table.objects[object.0 as usize].field as usize,
            ty: ty.clone(),
            type_name: type_name::format_type(
                types,
                argument.ty,
                type_name::Spelling::LiteralDigest,
            )?,
            points,
        })
    }

    pub(super) fn digest(&self) -> String {
        let points = self
            .points
            .iter()
            .map(|p| format!("{}:{}", p.digest, self.type_name))
            .collect::<Vec<_>>()
            .join(", ");
        format!("SEARCH(${}, Sarg[{points}]:{})", self.field, self.type_name)
    }

    pub(super) fn sql(
        &self,
        field: &impl Fn(usize, u8) -> Result<String, Error>,
    ) -> Result<String, Error> {
        let list = self
            .points
            .iter()
            .map(|p| p.sql.as_str())
            .collect::<Vec<_>>()
            .join(", ");
        Ok(format!("{} IN ({list})", field(self.field, 2)?))
    }

    pub(super) fn lower(
        &self,
        ids: &mut Ids,
        row: &mut dyn ExpressionInputs,
        position: &Value,
    ) -> Result<Value, Error> {
        let nullable = row.field_nullable(self.field)?;
        let layout = ColumnLayout::scalar(&self.ty)?;
        let result_type = ids.singleton(CircuitType::Bool, "BOOL", nullable);
        let type_ref = reference(&result_type)?;
        let mut level = Vec::with_capacity(self.points.len());
        for point in &self.points {
            let mut comparison = ids.node("DBSPBinaryExpression", position);
            comparison["type"] = type_ref.clone();
            comparison["left"] = row.read_owned(ids, self.field)?;
            let mut ty = layout.node(ids);
            comparison["right"] = point.expression(ids, &self.ty, &mut ty, None)?;
            comparison["opcode"] = "EQ".into();
            level.push(comparison);
        }
        // Pair adjacent terms at each level, carrying an odd term forward.
        while level.len() > 1 {
            let mut next = Vec::with_capacity(level.len().div_ceil(2));
            let mut terms = level.into_iter();
            while let Some(left) = terms.next() {
                let Some(right) = terms.next() else {
                    next.push(left);
                    break;
                };
                let mut or = ids.node("DBSPBinaryExpression", position);
                or["type"] = type_ref.clone();
                or["left"] = left;
                or["right"] = right;
                or["opcode"] = "OR".into();
                next.push(or);
            }
            level = next;
        }
        let mut result = level.pop().expect("nonempty point set");
        result["type"] = result_type;
        Ok(result)
    }
}
