//! Lower the character SPLIT overloads over columns and retained literals.
use super::{computed::function_path, literal::ProjectedLiteral};
use crate::{
    closure::ExpressionInputs,
    source_table::{expression_range, ColumnLayout, Ids},
    Error,
};
use feldera_sql_rel_model::{
    expression_objects::{ExpressionObject, ObjectKind},
    expressions::ExprId,
    program::Program,
    types::{Cardinality, Precision, TypeKind},
};
use serde_json::Value;

enum Argument {
    Column(usize),
    Literal(Box<ProjectedLiteral>),
}

pub(crate) struct SplitCall {
    arguments: Vec<Argument>,
    function: String,
    layout: ColumnLayout,
    position: Value,
}

impl SplitCall {
    pub(super) fn resolve(
        program: &Program,
        expr: &ExpressionObject,
        args: &[ExprId],
    ) -> Result<Self, Error> {
        let types = &program.table.type_table;
        let ty = &types.types[expr.ty.0 as usize];
        let TypeKind::Array {
            element,
            cardinality: Cardinality::Unbounded,
        } = ty.kind
        else {
            return Err(Error("expected an array result for SPLIT".into()));
        };
        let element = &types.types[element.0 as usize];
        if !(1..=2).contains(&args.len())
            || element.nullable
            || !matches!(
                element.kind,
                TypeKind::Character {
                    fixed: false,
                    length: Precision::Unspecified,
                    ..
                }
            )
        {
            return Err(Error(
                "SPLIT requires one or two arguments and a VARCHAR element type".into(),
            ));
        }
        let mut function = format!("split{}", args.len());
        let mut arguments = Vec::with_capacity(args.len());
        let mut nullable = false;
        for &id in args {
            let expr = &program.expressions.expressions[id.0 as usize];
            let sql_type = &types.types[expr.ty.0 as usize];
            if !matches!(
                sql_type.kind,
                TypeKind::Character { .. } | TypeKind::Null {}
            ) {
                return Err(Error("expected a character argument to SPLIT".into()));
            }
            nullable |= sql_type.nullable;
            function.push(if sql_type.nullable { 'N' } else { '_' });
            let arg = match &expr.kind {
                ObjectKind::InputRef { object } => {
                    Argument::Column(program.table.objects[object.0 as usize].field as usize)
                }
                _ => Argument::Literal(Box::new(match ProjectedLiteral::wrapped(program, id)? {
                    Some(wrapped) => wrapped,
                    None => ProjectedLiteral::resolve(program, id)?,
                })),
            };
            arguments.push(arg);
        }
        if ty.nullable != nullable {
            return Err(Error(
                "SPLIT result nullability differs from its operands".into(),
            ));
        }
        let column = types
            .column_type(expr.ty)
            .ok_or_else(|| Error("unsupported SPLIT result type".into()))?;
        Ok(Self {
            arguments,
            function,
            layout: ColumnLayout::lower(&column)?,
            position: expression_range(&expr.position),
        })
    }

    pub(super) fn digest(&self) -> String {
        let args = self
            .arguments
            .iter()
            .map(|arg| match arg {
                Argument::Column(index) => format!("${index}"),
                Argument::Literal(value) => value.digest.clone(),
            })
            .collect::<Vec<_>>();
        format!("SPLIT({})", args.join(", "))
    }

    pub(super) fn sql(
        &self,
        column: impl Fn(usize) -> Result<String, Error>,
    ) -> Result<String, Error> {
        let args = self
            .arguments
            .iter()
            .map(|arg| match arg {
                Argument::Column(index) => column(*index),
                Argument::Literal(value) => Ok(value.value.sql.clone()),
            })
            .collect::<Result<Vec<_>, _>>()?;
        Ok(format!("SPLIT({})", args.join(", ")))
    }

    pub(super) fn lower(
        &self,
        ids: &mut Ids,
        parameter: &mut dyn ExpressionInputs,
    ) -> Result<Value, Error> {
        let mut arguments = Vec::with_capacity(self.arguments.len());
        for arg in &self.arguments {
            arguments.push(match arg {
                Argument::Column(index) => parameter.read_cloned(ids, *index)?,
                Argument::Literal(literal) => {
                    let value = literal.lower(ids)?;
                    if matches!(literal.ty.kind, TypeKind::Null {}) {
                        let mut cast = ids.generated("DBSPCastExpression");
                        cast["source"] = value;
                        cast["type"] =
                            ids.singleton(feldera_sql_ir::TypeKind::String, "STRING", true);
                        cast["safe"] = "SqlUnsafe".into();
                        cast
                    } else {
                        value
                    }
                }
            });
        }
        let mut expr = ids.node("DBSPApplyExpression", &self.position);
        expr["type"] = self.layout.node(ids);
        expr["function"] = function_path(ids, &self.function);
        expr["arguments"] = arguments.into();
        Ok(expr)
    }
}
