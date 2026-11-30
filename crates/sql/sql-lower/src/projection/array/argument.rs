use super::{ArrayConstructor, EmptyArrayCast};
use crate::projection::{
    array_transform::ArrayCall,
    computed::{Computed, LambdaParameter},
};
use crate::{
    Error, closure::ExpressionInputs, projection::literal::ProjectedLiteral, source_table::Ids,
};
use feldera_sql_rel_model::{
    expression_objects::ObjectKind, expressions::ExprId, operators::OperatorObject,
    program::Program,
};
use serde_json::Value;

pub(in crate::projection) enum ArrayArgument {
    Column(usize),
    LambdaParameter(Box<LambdaParameter>),
    Literal(Box<ProjectedLiteral>),
    Constructor(Box<ArrayConstructor>),
    EmptyCast(Box<EmptyArrayCast>),
    Computed(Box<Computed>),
    Transform(Box<ArrayCall>),
}

impl ArrayArgument {
    pub(in crate::projection) fn resolve(program: &Program, id: ExprId) -> Result<Self, Error> {
        let mut limits = feldera_sql_rel_model::ValidationLimits::default();
        Self::resolve_child(program, id, &mut limits.references, limits.depth)
    }

    pub(in crate::projection) fn resolve_child(
        program: &Program,
        id: ExprId,
        budget: &mut usize,
        depth: usize,
    ) -> Result<Self, Error> {
        let expr = &program.expressions.expressions[id.0 as usize];
        Ok(match expr.kind {
            ObjectKind::LambdaRef { .. } => {
                Self::LambdaParameter(Box::new(LambdaParameter::resolve(program, id)?))
            }
            ObjectKind::InputRef { object } => {
                Self::Column(program.table.objects[object.0 as usize].field as usize)
            }
            ObjectKind::Literal { .. } => {
                Self::Literal(Box::new(ProjectedLiteral::resolve(program, id)?))
            }
            ObjectKind::Call { .. } if let Some(cast) = EmptyArrayCast::resolve(program, id)? => {
                Self::EmptyCast(Box::new(cast))
            }
            ObjectKind::Call { .. }
                if let Some(call) = ArrayCall::resolve_child(program, expr, budget, depth)? =>
            {
                Self::Transform(Box::new(call))
            }
            ObjectKind::Call { .. }
                if program
                    .expressions
                    .scalar_call(id)
                    .is_some_and(|(op, _)| *op == OperatorObject::array_constructor()) =>
            {
                Self::Constructor(Box::new(ArrayConstructor::resolve_child(
                    program, id, budget, depth,
                )?))
            }
            ObjectKind::Call { .. } => {
                Self::Computed(Box::new(Computed::from_expr(program, id, budget, depth)?))
            }
            _ => return Err(Error("expected an ARRAY operand".into())),
        })
    }

    pub(in crate::projection) fn digest(&self) -> String {
        match self {
            Self::LambdaParameter(p) => p.name.clone(),
            Self::Computed(call) => call.digest(),
            Self::Column(i) => format!("${i}"),
            Self::Literal(lit) => lit.digest.clone(),
            Self::Constructor(a) => a.digest.clone(),
            Self::EmptyCast(a) => a.digest.clone(),
            Self::Transform(a) => a.digest(),
        }
    }

    pub(in crate::projection) fn sql(
        &self,
        column: &dyn Fn(usize) -> Result<String, Error>,
    ) -> Result<String, Error> {
        match self {
            Self::LambdaParameter(p) => Ok(crate::projection::quote(&p.name)),
            Self::Computed(call) => call.sql(&|i, _| column(i)),
            Self::Column(i) => column(*i),
            Self::Literal(lit) => Ok(lit.value.sql.clone()),
            Self::Constructor(a) => a.sql(&|i, _| column(i)),
            Self::EmptyCast(a) => Ok(a.sql.clone()),
            Self::Transform(a) => a.sql(column),
        }
    }

    pub(in crate::projection) fn lower(
        &self,
        ids: &mut Ids,
        row: &mut dyn ExpressionInputs,
        owned: bool,
    ) -> Result<Value, Error> {
        match self {
            Self::LambdaParameter(p) => p.read(ids, owned),
            Self::Computed(call) => call.lower(ids, row),
            Self::Column(i) if owned => row.read_cloned(ids, *i),
            Self::Column(i) => row.read(ids, *i),
            Self::Literal(lit) => lit.lower(ids),
            Self::Constructor(a) => a.lower(ids, row),
            Self::EmptyCast(a) => Ok(a.lower(ids)),
            Self::Transform(a) => a.lower(ids, row),
        }
    }
}
