//! Rex literal digests include types unless Calcite can infer them from the spelling.

use crate::{
    source_table::{expression_range, ColumnLayout, Ids},
    values::{scalar::ScalarLiteral, type_name},
    Error,
};
use feldera_sql_rel_model::{
    expression_objects::ObjectKind,
    expressions::ExprId,
    literals::LiteralValue,
    program::Program,
    types::{IntegerWidth, Precision, SqlType, TypeKind},
};
use serde_json::Value;

pub(crate) struct ProjectedLiteral {
    pub(super) ty: SqlType,
    pub(super) value: ScalarLiteral,
    cast_type: String,
    type_text: String,
    composite_layout: Option<Box<ColumnLayout>>,
    wrapper_position: Option<Value>,
    pub(super) digest: String,
}

impl ProjectedLiteral {
    pub(super) fn resolve(program: &Program, id: ExprId) -> Result<Self, Error> {
        let expr = &program.expressions.expressions[id.0 as usize];
        let ObjectKind::Literal { literal } = &expr.kind else {
            return Err(Error("expected a scalar literal".into()));
        };
        let types = &program.table.type_table;
        let ty = &types.types[expr.ty.0 as usize];
        let value = ScalarLiteral::resolve(ty, &literal.value)?;
        let type_text = type_name::format_type(types, expr.ty, type_name::Spelling::LiteralDigest)?;
        let composite = matches!(
            ty.kind,
            TypeKind::Row { .. } | TypeKind::Array { .. } | TypeKind::Map { .. }
        );
        let (cast_type, composite_layout) = if composite {
            let column = types
                .column_type(expr.ty)
                .ok_or_else(|| Error("unsupported nested literal type".into()))?;
            (
                type_name::format_type(types, expr.ty, type_name::Spelling::CastSql)?,
                Some(Box::new(ColumnLayout::lower(&column)?)),
            )
        } else if matches!(ty.kind, TypeKind::Decimal { .. }) {
            (
                type_name::format_type(types, expr.ty, type_name::Spelling::CastSql)?,
                None,
            )
        } else {
            (type_text.replace('"', "`"), None)
        };
        let skip_type = !ty.nullable
            && match (&ty.kind, &literal.value) {
                (
                    TypeKind::Boolean {}
                    | TypeKind::Date {}
                    | TypeKind::Integer {
                        width: IntegerWidth::I32,
                        signed: true,
                    }
                    | TypeKind::Time {
                        precision: Precision::Specified(0),
                        ..
                    }
                    | TypeKind::Timestamp {
                        precision: Precision::Specified(0),
                        ..
                    },
                    _,
                ) => true,
                (
                    TypeKind::Character {
                        fixed: true,
                        length: Precision::Specified(n),
                        ..
                    },
                    LiteralValue::Character { value },
                ) => value.encode_utf16().count() == *n as usize,
                _ => false,
            };
        let digest = if skip_type {
            value.digest.clone()
        } else {
            format!("{}:{type_text}", value.digest)
        };
        Ok(Self {
            ty: ty.clone(),
            value,
            type_text,
            cast_type,
            composite_layout,
            wrapper_position: None,
            digest,
        })
    }

    /// Calcite wraps a supplementary string to preserve its VARCHAR type and
    /// token position while leaving the original CHAR literal in the Rex tree.
    pub(super) fn wrapped(program: &Program, id: ExprId) -> Result<Option<Self>, Error> {
        let Some((child, _)) = program.non_bmp_literal_input(id) else {
            return Ok(None);
        };
        let wrapper = &program.expressions.expressions[id.0 as usize];
        let mut literal = Self::resolve(program, child)?;
        literal.ty = program.table.type_table.types[wrapper.ty.0 as usize].clone();
        literal.wrapper_position = Some(expression_range(&wrapper.position));
        literal.digest = format!("NON_BMP_LITERAL({})", literal.digest);
        Ok(Some(literal))
    }

    pub(super) fn has_wrapper(&self) -> bool {
        self.wrapper_position.is_some()
    }

    pub(super) fn sql(&self) -> String {
        if self.wrapper_position.is_some() {
            format!("({})", self.value.sql)
        } else if self.ty.nullable && !matches!(self.ty.kind, TypeKind::Null {}) {
            self.cast_sql()
        } else {
            self.value.sql.clone()
        }
    }

    pub(super) fn cast_sql(&self) -> String {
        format!("CAST({} AS {})", self.value.sql, self.cast_type)
    }

    pub(super) fn cast_digest(&self) -> String {
        format!("CAST({}):{}", self.digest, self.type_text)
    }

    pub(super) fn lower(&self, ids: &mut Ids) -> Result<Value, Error> {
        let mut ty = match &self.composite_layout {
            Some(layout) => layout.node(ids),
            None => ColumnLayout::scalar(&self.ty)?.node(ids),
        };
        let mut value = self.value.expression(ids, &self.ty, &mut ty, None)?;
        if let Some(position) = &self.wrapper_position {
            value["sourceEmpty"] = false.into();
            value["position"] = position.clone();
        }
        Ok(value)
    }
}
