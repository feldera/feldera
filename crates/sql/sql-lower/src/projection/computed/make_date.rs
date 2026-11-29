//! Lower each MAKE_DATE argument to the signed 32-bit integer the runtime expects.
use super::{Computed, Operand};
use crate::{
    closure::RowParameter,
    projection::{interval_count::cast, literal::ProjectedLiteral},
    source_table::{ColumnLayout, Ids},
    Error,
};
use feldera_sql_rel_model::{
    expression_objects::ObjectKind, expressions::ExprId, operators::RuntimeFunction,
    program::Program, types::SqlType,
};
use serde_json::Value;

pub(super) struct MakeDate {
    arguments: [(Operand, Option<ColumnLayout>); 3],
    function: String,
}

impl MakeDate {
    pub(super) fn resolve(
        program: &Program,
        ids: [ExprId; 3],
        result: &SqlType,
        budget: &mut usize,
        depth: usize,
    ) -> Result<Self, Error> {
        let types = &program.table.type_table;
        let argument_types = ids.map(|id| program.expressions.expressions[id.0 as usize].ty);
        if RuntimeFunction::MakeDate
            .result(types, argument_types)
            .as_ref()
            != Some(result)
        {
            return Err(Error(
                "expected three integers and a nullable DATE result for MAKE_DATE".into(),
            ));
        }
        let mut function = String::from("make_date");
        let mut argument = |id: ExprId| {
            let expr = &program.expressions.expressions[id.0 as usize];
            let ty = &types.types[expr.ty.0 as usize];
            function.push(if ty.nullable { 'N' } else { '_' });
            let value = if matches!(expr.kind, ObjectKind::Literal { .. }) {
                Operand::Literal(Box::new(ProjectedLiteral::resolve(program, id)?))
            } else {
                Operand::resolve(program, id, budget, depth)?
            };
            Ok::<_, Error>((value, crate::integer::runtime_i32_cast(ty)?))
        };
        let [year, month, day] = ids;
        Ok(Self {
            arguments: [argument(year)?, argument(month)?, argument(day)?],
            function,
        })
    }

    pub(super) fn digest(&self) -> String {
        let [year, month, day] = self.arguments.each_ref().map(|(arg, _)| arg.digest());
        format!("make_date({year}, {month}, {day})")
    }

    pub(super) fn sql(
        &self,
        column: &impl Fn(usize, u8) -> Result<String, Error>,
    ) -> Result<String, Error> {
        let [year, month, day] = self.arguments.each_ref().map(|(arg, _)| arg.sql(column, 0));
        Ok(format!("MAKE_DATE({}, {}, {})", year?, month?, day?))
    }

    pub(super) fn lower(
        &self,
        ids: &mut Ids,
        call: &Computed,
        row: &mut RowParameter,
    ) -> Result<Value, Error> {
        let mut args = Vec::with_capacity(3);
        for (arg, target) in &self.arguments {
            let mut value = arg.lower(ids, row)?;
            if let Some(target) = target {
                let ty = target.type_node_with_origin(ids, matches!(arg, Operand::Literal(_)));
                value = cast(ids, &call.position, value, ty);
            }
            args.push(value);
        }
        Ok(call.apply(ids, &self.function, args))
    }
}
