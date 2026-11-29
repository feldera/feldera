//! A DBSP closure parameter borrows an anonymous tuple. Each field read has
//! its own dereference node and shares the variable binding with other reads.
use super::{
    source_table::{Ids, RowLayout},
    view::reference,
    Error,
};
use serde_json::{json, Value};

pub(super) struct RowParameter {
    name: String,
    ty: Value,
    tuple: Value,
    variable: Value,
    fields: Vec<ParameterField>,
}

struct ParameterField {
    ty: Value,
    needs_clone: bool,
}

impl RowParameter {
    pub(super) fn new(ids: &mut Ids, layout: &RowLayout<'_>, ordinal: u64) -> Result<Self, Error> {
        let position = super::source_table::range(0, 0, 0, 0);
        let tuple = layout.tuple(ids, &position, true);
        let tuple_ref = reference(&tuple)?;
        let fields = tuple["tupFields"]
            .as_array()
            .expect("constructed tuple")
            .iter()
            .enumerate()
            .map(|(index, field)| {
                Ok(ParameterField {
                    ty: reference(field)?,
                    needs_clone: layout.column_layout(index).needs_clone(),
                })
            })
            .collect::<Result<_, Error>>()?;
        let mut ty = ids.node("DBSPTypeRef", &position);
        ty["type"] = tuple;
        ty["mutable"] = false.into();
        ty["code"] = "REF".into();
        ty["mayBeNull"] = false.into();
        let name = format!("t_{ordinal}");
        let mut variable = ids.generated("DBSPVariablePath");
        variable["type"] = reference(&ty)?;
        variable["variable"] = name.clone().into();
        Ok(Self {
            name,
            ty,
            tuple: tuple_ref,
            variable,
            fields,
        })
    }

    pub(super) fn field_type(&self, index: usize) -> Result<&Value, Error> {
        self.fields
            .get(index)
            .map(|field| &field.ty)
            .ok_or_else(|| Error("field outside input row".into()))
    }

    pub(super) fn array_element_type(&self, index: usize) -> Result<&Value, Error> {
        self.ty["type"]["tupFields"][index]["typeArgs"]
            .get(0)
            .ok_or_else(|| Error("expected an array element in the parameter tuple".into()))
    }

    pub(super) fn read_owned(&mut self, ids: &mut Ids, index: usize) -> Result<Value, Error> {
        let field = self
            .fields
            .get(index)
            .ok_or_else(|| Error("field outside input row".into()))?;
        if field.needs_clone {
            self.read_cloned(ids, index)
        } else {
            self.read(ids, index)
        }
    }

    pub(super) fn read_cloned(&mut self, ids: &mut Ids, index: usize) -> Result<Value, Error> {
        let field = self.read(ids, index)?;
        let mut clone = ids.generated("DBSPCloneExpression");
        clone["type"] = field["type"].clone();
        clone["expression"] = field;
        Ok(clone)
    }

    pub(super) fn read(&mut self, ids: &mut Ids, index: usize) -> Result<Value, Error> {
        let field_type = self.field_type(index)?.clone();
        let mut deref = ids.generated("DBSPDerefExpression");
        let var_ref = reference(&self.variable)?;
        deref["expression"] = std::mem::replace(&mut self.variable, var_ref);
        deref["type"] = self.tuple.clone();
        let mut field = ids.generated("DBSPFieldExpression");
        field["expression"] = deref;
        field["type"] = field_type;
        field["fieldNo"] = index.into();
        Ok(field)
    }

    /// A closure returning a field writes the type definition in resultType,
    /// which the checkpoint reader visits before the parameter tuple.
    pub(super) fn take_result_type(&mut self, index: usize) -> Result<Value, Error> {
        let field = self.ty["type"]["tupFields"]
            .get_mut(index)
            .ok_or_else(|| Error("result field outside input row".into()))?;
        let field_ref = reference(field)?;
        Ok(std::mem::replace(field, field_ref))
    }

    pub(super) fn close(
        self,
        ids: &mut Ids,
        result: Value,
        body: Value,
        position: &Value,
    ) -> Result<Value, Error> {
        let mut param = ids.generated("DBSPParameter");
        param["type"] = reference(&self.ty)?;
        param["name"] = self.name.into();
        let mut ty = ids.generated("DBSPTypeFunction");
        ty["resultType"] = result;
        ty["parameterTypes"] = json!([self.ty]);
        ty["code"] = "FUNCTION".into();
        ty["mayBeNull"] = false.into();
        let mut closure = ids.node("DBSPClosureExpression", position);
        closure["type"] = ty;
        closure["parameters"] = json!([param]);
        closure["body"] = body;
        Ok(closure)
    }
}
