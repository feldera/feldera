//! Emit SQL function declarations with scalar parameters bound by ordinal.
use super::{
    Error,
    closure::{ExpressionInputs, ParameterField},
    projection::Operand,
    source_table::{ColumnLayout, Ids, location, range},
    view::reference,
};
use feldera_sql_rel_model::{
    TypeId,
    operators::{FunctionBody, FunctionParameter, OperatorObject, OperatorObjectId},
    program::Program,
};
use serde_json::{Value, json};
use std::collections::HashSet;

struct Parameter {
    field: ParameterField,
    declaration: Value,
}
struct Parameters(Vec<Parameter>);

impl ExpressionInputs for Parameters {
    fn field(&self, index: usize) -> Result<&ParameterField, Error> {
        self.0
            .get(index)
            .map(|p| &p.field)
            .ok_or_else(|| Error("function parameter outside signature".into()))
    }
    fn component_type(&self, index: usize, path: &[usize]) -> Result<Value, Error> {
        let parameter = self
            .0
            .get(index)
            .ok_or_else(|| Error("function parameter outside signature".into()))?;
        super::closure::component_ref(&parameter.declaration["type"], path)
    }
    fn type_position<'a>(&'a self, ty: &'a Value) -> Option<&'a Value> {
        if let Some(id) = ty.get("node") {
            self.0
                .iter()
                .find(|p| p.field.ty.get("node") == Some(id))?
                .field
                .position
                .as_ref()
        } else {
            ty.get("position")
        }
    }
    fn read(&mut self, ids: &mut Ids, index: usize) -> Result<Value, Error> {
        let ty = self.field_type(index)?.clone();
        let mut variable = ids.generated("DBSPVariablePath");
        variable["type"] = ty;
        variable["variable"] = self.0[index].declaration["name"].clone();
        Ok(variable)
    }
}

pub(super) fn layout(program: &Program, ty: TypeId) -> Result<ColumnLayout, Error> {
    let column = program
        .table
        .type_table
        .column_type(ty)
        .ok_or_else(|| Error("unsupported SQL function type".into()))?;
    ColumnLayout::lower(&column)
}

impl Parameters {
    fn new(program: &Program, ids: &mut Ids, params: &[FunctionParameter]) -> Result<Self, Error> {
        let mut names: HashSet<_> = params.iter().map(|p| p.name.clone()).collect();
        let mut inputs = Vec::with_capacity(params.len());
        let zero = range(0, 0, 0, 0);
        for (index, param) in params.iter().enumerate() {
            let legal = param
                .name
                .chars()
                .enumerate()
                .all(|(i, c)| c == '_' || c.is_alphabetic() || (i > 0 && c.is_numeric()));
            let name = if legal {
                param.name.clone()
            } else {
                let mut name = format!("__feldera_arg_{index}");
                while !names.insert(name.clone()) {
                    name.push('_');
                }
                name
            };
            let layout = layout(program, param.ty)?;
            let ty = layout.node(ids);
            let field = ParameterField {
                ty: reference(&ty)?,
                position: ty.get("position").cloned(),
                needs_clone: layout.needs_clone(),
                nullable: layout.nullable(),
                null_type: layout.is_null_type(),
            };
            let mut declaration = ids.node("DBSPParameter", &zero);
            declaration["type"] = ty;
            declaration["name"] = name.into();
            inputs.push(Parameter { field, declaration });
        }
        Ok(Self(inputs))
    }
}

pub(super) fn external_result(ids: &mut Ids, success: Value) -> Value {
    let mut error = ids.generated("DBSPTypeUser");
    error["name"] = "dyn std::error::Error".into();
    error["typeArgs"] = json!([]);
    error["code"] = "USER".into();
    error["mayBeNull"] = false.into();
    let zero = range(0, 0, 0, 0);
    let mut boxed = ids.node("DBSPTypeUser", &zero);
    boxed["name"] = "Box".into();
    boxed["typeArgs"] = json!([error]);
    boxed["code"] = "USER".into();
    boxed["mayBeNull"] = false.into();
    let mut result = ids.node("DBSPTypeResult", &zero);
    result["name"] = "Result".into();
    result["typeArgs"] = json!([success, boxed]);
    result["code"] = "RESULT".into();
    result["mayBeNull"] = false.into();
    result
}

pub(super) fn declare(
    checkpoint: &mut Value,
    seen: &mut HashSet<(&'static str, u32)>,
    ids: &mut Ids,
    program: &Program,
    id: OperatorObjectId,
) -> Result<(), Error> {
    let OperatorObject::Function {
        name,
        return_type,
        parameters,
        diagnostic,
        generated,
        body,
        ..
    } = &program.expressions.operator_objects[id.0 as usize]
    else {
        return Err(Error("expected a function declaration".into()));
    };
    let mut inputs = Parameters::new(program, ids, parameters)?;
    let output = layout(program, *return_type)?;
    let position = location(&diagnostic.origin);
    let context = checkpoint["diagnostics"]["context"].clone();
    let messages = checkpoint["diagnostics"]["messages"]
        .as_array_mut()
        .expect("system diagnostics");
    super::source_table::precision_warnings(
        std::iter::once(*return_type).chain(parameters.iter().map(|p| p.ty)),
        &program.table.type_table,
        &position,
        &context,
        seen,
        messages,
    );
    let mut ty = output.node(ids);
    let body = match body {
        FunctionBody::External {} if !generated => {
            ty = external_result(ids, ty);
            None
        }
        FunctionBody::ObjectSql {
            environment, root, ..
        } => {
            let input = program.expressions.environments[environment.0 as usize].input;
            let row = program.table.environments[input.0 as usize].row;
            super::projection::expression_warnings(
                program,
                std::slice::from_ref(root),
                row,
                &context,
                seen,
                messages,
            )?;
            let expr = Operand::from_root(program, *root)?;
            let mut body = expr.lower(ids, &mut inputs)?;
            let source = layout(program, program.expressions.expressions[root.0 as usize].ty)?;
            if !source.same_stream_type(&output) {
                let pos = body.get("position").cloned();
                let mut cast = match pos {
                    Some(pos) => ids.node("DBSPCastExpression", &pos),
                    None => ids.generated("DBSPCastExpression"),
                };
                cast["source"] = body;
                cast["type"] = reference(&ty)?;
                cast["safe"] = "SqlUnsafe".into();
                body = cast;
            }
            Some(body)
        }
        _ => return Err(Error("unsupported generated function body".into())),
    };
    let mut function = ids.node("DBSPFunction", &position);
    function["returnType"] = ty;
    function["parameters"] = inputs.0.into_iter().map(|p| p.declaration).collect();
    function["name"] = name.as_str().into();
    function["annotations"] = json!([]);
    if let Some(body) = body {
        function["body"] = body;
    }
    let mut item = ids.node("DBSPFunctionItem", &position);
    item["function"] = function;
    checkpoint["circuit"]["declarations"]
        .as_array_mut()
        .expect("system circuit declarations")
        .push(json!({"class":"DBSPDeclaration", "id":ids.next_operator(), "item":item}));
    Ok(())
}
