//! ARRAY_FILTER invokes a predicate on a borrowed array element.
use super::{Computed, Operand};
use crate::{
    Error,
    closure::ExpressionInputs,
    functions::layout,
    projection::{array::ArrayArgument, quote},
    source_table::{ColumnLayout, Ids, range},
    view::reference,
};
use feldera_sql_rel_model::{
    expression_objects::ObjectKind,
    expressions::ExprId,
    program::Program,
    types::{SqlType, TypeKind},
};
use serde_json::{Value, json};

pub(crate) struct LambdaParameter {
    pub(in crate::projection) name: String,
    layout: ColumnLayout,
}

impl LambdaParameter {
    pub(in crate::projection) fn resolve(program: &Program, id: ExprId) -> Result<Self, Error> {
        let expr = &program.expressions.expressions[id.0 as usize];
        let ObjectKind::LambdaRef { name, .. } = &expr.kind else {
            return Err(Error("expected a lambda parameter".into()));
        };
        Ok(Self {
            name: name.clone(),
            layout: layout(program, expr.ty)?,
        })
    }

    fn reference_type(&self, ids: &mut Ids) -> Value {
        let mut ty = ids.node("DBSPTypeRef", &range(0, 0, 0, 0));
        ty["type"] = self.layout.node(ids);
        ty["mutable"] = false.into();
        ty["code"] = "REF".into();
        ty["mayBeNull"] = false.into();
        ty
    }

    pub(in crate::projection) fn read(&self, ids: &mut Ids, owned: bool) -> Result<Value, Error> {
        let ref_type = self.reference_type(ids);
        let ty = reference(&ref_type["type"])?;
        let mut variable = ids.generated("DBSPVariablePath");
        variable["type"] = ref_type;
        variable["variable"] = self.name.as_str().into();
        let mut read = ids.generated("DBSPDerefExpression");
        read["type"] = ty.clone();
        read["expression"] = variable;
        if owned && self.layout.needs_clone() {
            let mut cloned = ids.generated("DBSPCloneExpression");
            cloned["expression"] = read;
            cloned["type"] = ty;
            Ok(cloned)
        } else {
            Ok(read)
        }
    }
}

pub(super) struct ArrayFilter {
    array: ArrayArgument,
    parameter: LambdaParameter,
    predicate: Operand,
    predicate_nullable: bool,
}

impl ArrayFilter {
    pub(super) fn resolve(
        program: &Program,
        array: ExprId,
        lambda: ExprId,
        result: &SqlType,
        budget: &mut usize,
        depth: usize,
    ) -> Result<Self, Error> {
        let graph = &program.expressions.expressions;
        let types = &program.table.type_table.types;
        let input = &types[graph[array.0 as usize].ty.0 as usize];
        let ObjectKind::Lambda { parameters, body } = &graph[lambda.0 as usize].kind else {
            return Err(Error("expected an ARRAY_FILTER lambda".into()));
        };
        let (TypeKind::Array { element, .. }, &[parameter]) = (&input.kind, parameters.as_slice())
        else {
            return Err(Error(
                "ARRAY_FILTER expects an array and a single lambda parameter".into(),
            ));
        };
        let predicate_type = &types[graph[body.0 as usize].ty.0 as usize];
        if input != result
            || types[graph[parameter.0 as usize].ty.0 as usize] != types[element.0 as usize]
            || !matches!(predicate_type.kind, TypeKind::Boolean {})
        {
            return Err(Error("incompatible ARRAY_FILTER signature".into()));
        }
        Ok(Self {
            array: ArrayArgument::resolve_child(program, array, budget, depth)?,
            parameter: LambdaParameter::resolve(program, parameter)?,
            predicate: Operand::resolve(program, *body, budget, depth)?,
            predicate_nullable: predicate_type.nullable,
        })
    }

    pub(super) fn digest(&self) -> String {
        format!(
            "array_filter({}, ({}) -> {})",
            self.array.digest(),
            self.parameter.name,
            self.predicate.digest()
        )
    }

    pub(super) fn sql(
        &self,
        column: &impl Fn(usize, u8) -> Result<String, Error>,
    ) -> Result<String, Error> {
        Ok(format!(
            "ARRAY_FILTER({}, {} -> {})",
            self.array.sql(&|i| column(i, 0))?,
            quote(&self.parameter.name),
            self.predicate.sql(column, 0)?
        ))
    }

    pub(super) fn lower(
        &self,
        ids: &mut Ids,
        call: &Computed,
        row: &mut dyn ExpressionInputs,
    ) -> Result<Value, Error> {
        let array = self.array.lower(ids, row, true)?;
        let param_type = self.parameter.reference_type(ids);
        let mut param = ids.node("DBSPParameter", &range(0, 0, 0, 0));
        param["name"] = self.parameter.name.as_str().into();
        param["type"] = reference(&param_type)?;
        let mut body = self.predicate.lower(ids, row)?;
        let mut signature = ids.generated("DBSPTypeFunction");
        let result = body["type"].take();
        body["type"] = reference(&result)?;
        signature["resultType"] = result;
        signature["parameterTypes"] = json!([param_type]);
        signature["code"] = "FUNCTION".into();
        signature["mayBeNull"] = false.into();
        let mut closure = ids.generated("DBSPClosureExpression");
        closure["type"] = signature;
        closure["parameters"] = json!([param]);
        closure["body"] = body;
        let suffix = |nullable| if nullable { 'N' } else { '_' };
        let name = format!(
            "array_filter{}{}",
            suffix(call.result.nullable()),
            suffix(self.predicate_nullable)
        );
        Ok(call.apply(ids, &name, vec![array, closure]))
    }
}
