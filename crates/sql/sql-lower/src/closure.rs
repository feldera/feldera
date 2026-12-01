//! A DBSP closure parameter borrows an anonymous tuple. Each field read has
//! its own dereference node and shares the variable binding with other reads.
use super::{
    source_table::{Ids, RowLayout},
    view::reference,
    Error,
};
use feldera_sql_ir::{CircuitEditor, ExpressionId, Field, NodeId};
use serde_json::{json, Value};

pub(super) fn edge(id: impl Into<NodeId>) -> Field {
    Field::Reference(id.into())
}

pub(super) fn located(
    edit: &mut CircuitEditor,
    expr: ExpressionId,
    position: &Value,
) -> Result<ExpressionId, Error> {
    let id = edit.derive_inner(
        expr.into(),
        [
            ("sourceEmpty", Field::Data(false.into())),
            ("position", Field::Data(position.clone())),
        ],
    )?;
    Ok(edit.expression(id)?)
}

pub(super) struct RowParameter<'a> {
    arena: Option<&'a CircuitEditor>,
    name: String,
    ty: Value,
    tuple: Value,
    variable: Value,
    fields: Vec<ParameterField>,
    first_column: usize,
}

#[derive(Clone)]
pub(super) struct ParameterField {
    pub(super) ty: Value,
    pub(super) position: Option<Value>,
    pub(super) needs_clone: bool,
    pub(super) nullable: bool,
    pub(super) null_type: bool,
}

pub(super) fn component_ref(mut ty: &Value, path: &[usize]) -> Result<Value, Error> {
    for &part in path {
        ty = ty["typeArgs"]
            .get(part)
            .ok_or_else(|| Error("missing collection type argument".into()))?;
    }
    reference(ty)
}

/// An expression reads fields by ordinal. A closure borrows a tuple, while a
/// SQL function receives each argument by value.
pub(crate) trait ExpressionInputs {
    fn field(&self, index: usize) -> Result<&ParameterField, Error>;
    fn component_type(&self, index: usize, path: &[usize]) -> Result<Value, Error>;
    fn type_position<'a>(&'a self, ty: &'a Value) -> Option<&'a Value>;
    fn read(&mut self, ids: &mut Ids, index: usize) -> Result<Value, Error>;

    fn field_type(&self, index: usize) -> Result<&Value, Error> {
        Ok(&self.field(index)?.ty)
    }
    fn field_nullable(&self, index: usize) -> Result<bool, Error> {
        Ok(self.field(index)?.nullable)
    }
    fn array_element_type(&self, index: usize) -> Result<Value, Error> {
        self.component_type(index, &[0])
    }
    fn read_owned(&mut self, ids: &mut Ids, index: usize) -> Result<Value, Error> {
        if self.field(index)?.needs_clone {
            self.read_cloned(ids, index)
        } else {
            self.read(ids, index)
        }
    }
    fn read_cloned(&mut self, ids: &mut Ids, index: usize) -> Result<Value, Error> {
        let field = self.read(ids, index)?;
        let mut clone = ids.generated("DBSPCloneExpression");
        clone["type"] = field["type"].clone();
        clone["expression"] = field;
        Ok(clone)
    }
}

impl<'a> RowParameter<'a> {
    pub(super) fn new(ids: &mut Ids, layout: &RowLayout<'_>, ordinal: u64) -> Result<Self, Error> {
        let position = super::source_table::range(0, 0, 0, 0);
        let tuple = layout.tuple(ids, &position, true);
        let fields = tuple["tupFields"]
            .as_array()
            .expect("constructed tuple")
            .iter()
            .enumerate()
            .map(|(index, field)| {
                Ok(ParameterField {
                    ty: reference(field)?,
                    position: field.get("position").cloned(),
                    nullable: layout.column_layout(index).nullable(),
                    null_type: layout.column_layout(index).is_null_type(),
                    needs_clone: layout.column_layout(index).needs_clone(),
                })
            })
            .collect::<Result<_, Error>>()?;
        Self::with_tuple(ids, tuple, fields, ordinal, Some(&position))
    }

    pub(super) fn with_tuple(
        ids: &mut Ids,
        tuple: Value,
        fields: Vec<ParameterField>,
        ordinal: u64,
        position: Option<&Value>,
    ) -> Result<Self, Error> {
        let tuple_ref = reference(&tuple)?;
        let mut ty = match position {
            Some(range) => ids.node("DBSPTypeRef", range),
            None => ids.generated("DBSPTypeRef"),
        };
        ty["type"] = tuple;
        ty["mutable"] = false.into();
        ty["code"] = "REF".into();
        ty["mayBeNull"] = false.into();
        let name = format!("t_{ordinal}");
        let mut variable = ids.generated("DBSPVariablePath");
        variable["type"] = reference(&ty)?;
        variable["variable"] = name.clone().into();
        Ok(Self {
            arena: None,
            name,
            ty,
            tuple: tuple_ref,
            variable,
            fields,
            first_column: 0,
        })
    }

    /// Borrow a variable already allocated in the circuit arena. Join
    /// expressions number both inputs together, even in a right-input filter.
    pub(super) fn borrowed(
        edit: &'a CircuitEditor,
        path: ExpressionId,
        first_column: usize,
    ) -> Result<Self, Error> {
        fn reference(id: NodeId) -> Value {
            let NodeId::Inner(id) = id else {
                unreachable!("inner expression or type")
            };
            json!({"node": id})
        }
        let ty = edit.expression_type(path)?;
        let tuple = edit.node(ty.into())?.edge("type")?;
        let fields = edit
            .node(tuple)?
            .edges("tupFields")?
            .into_iter()
            .map(|id| {
                let ty = edit.type_id(id)?;
                Ok(ParameterField {
                    ty: reference(id),
                    position: edit
                        .node(id)?
                        .field("position")
                        .map(|p| p.source_range().map(|r| json!(r)))
                        .transpose()?,
                    nullable: edit.nullable(ty)?,
                    null_type: edit.type_kind(ty)? == feldera_sql_ir::TypeKind::Null,
                    needs_clone: edit.requires_clone(ty)?,
                })
            })
            .collect::<Result<_, Error>>()?;
        let name = edit
            .node(path.into())?
            .data("variable")
            .and_then(Value::as_str)
            .ok_or_else(|| Error("expected a row variable".into()))?
            .to_owned();
        Ok(Self {
            arena: Some(edit),
            name,
            ty: reference(ty.into()),
            tuple: reference(tuple),
            variable: reference(path.into()),
            fields,
            first_column,
        })
    }

    pub(super) fn deref(&mut self, ids: &mut Ids) -> Result<Value, Error> {
        let mut deref = ids.generated("DBSPDerefExpression");
        let var_ref = reference(&self.variable)?;
        deref["expression"] = std::mem::replace(&mut self.variable, var_ref);
        deref["type"] = self.tuple.clone();
        Ok(deref)
    }

    fn local_column(&self, index: usize) -> Result<usize, Error> {
        index
            .checked_sub(self.first_column)
            .ok_or_else(|| Error("field precedes input row".into()))
    }
}

impl ExpressionInputs for RowParameter<'_> {
    fn field(&self, index: usize) -> Result<&ParameterField, Error> {
        self.fields
            .get(self.local_column(index)?)
            .ok_or_else(|| Error("field outside input row".into()))
    }

    /// A column expression references the type already defined in the input tuple.
    fn type_position<'a>(&'a self, ty: &'a Value) -> Option<&'a Value> {
        if let Some(id) = ty.get("node") {
            self.fields
                .iter()
                .find(|field| field.ty.get("node") == Some(id))?
                .position
                .as_ref()
        } else {
            ty.get("position")
        }
    }

    fn component_type(&self, index: usize, path: &[usize]) -> Result<Value, Error> {
        if let Some(edit) = self.arena {
            let id = self.field_type(index)?["node"]
                .as_u64()
                .ok_or_else(|| Error("missing parameter field type".into()))?;
            let mut ty = NodeId::Inner(id);
            for &part in path {
                ty = *edit
                    .node(ty)?
                    .edges("typeArgs")?
                    .get(part)
                    .ok_or_else(|| Error("missing collection type argument".into()))?;
            }
            let NodeId::Inner(id) = ty else {
                return Err(Error("expected inner collection type".into()));
            };
            Ok(json!({"node": id}))
        } else {
            component_ref(
                &self.ty["type"]["tupFields"][self.local_column(index)?],
                path,
            )
        }
    }

    fn read(&mut self, ids: &mut Ids, index: usize) -> Result<Value, Error> {
        let column = self.local_column(index)?;
        let field_type = self.field_type(index)?.clone();
        if self.fields[column].null_type {
            let mut literal = ids.generated("DBSPNullLiteral");
            literal["type"] = field_type;
            return Ok(literal);
        }
        let deref = self.deref(ids)?;
        let mut field = ids.generated("DBSPFieldExpression");
        field["expression"] = deref;
        field["type"] = field_type;
        field["fieldNo"] = column.into();
        Ok(field)
    }
}

impl RowParameter<'_> {
    /// Tuple-cast reduction substitutes a separate variable path for each field.
    pub(super) fn read_cast_field(&mut self, ids: &mut Ids, index: usize) -> Result<Value, Error> {
        if index != 0 {
            self.variable = ids.generated("DBSPVariablePath");
            self.variable["type"] = reference(&self.ty)?;
            self.variable["variable"] = self.name.clone().into();
        }
        self.read_owned(ids, index)
    }

    /// Move the parameter tuple definition to an enclosing node that owns it.
    pub(super) fn take_tuple(&mut self) -> Value {
        std::mem::replace(&mut self.ty["type"], self.tuple.clone())
    }

    pub(super) fn close(
        mut self,
        ids: &mut Ids,
        mut result: Value,
        body: Value,
        position: Option<&Value>,
    ) -> Result<Value, Error> {
        // Type-preserving operators such as NOT can return the type of a row
        // field. Java decodes resultType before the parameter tuple.
        if let Some(id) = result.get("node") {
            let definition = self
                .ty
                .get_mut("type")
                .and_then(|ty| ty.get_mut("tupFields"))
                .and_then(Value::as_array_mut)
                .and_then(|fields| fields.iter_mut().find(|field| field.get("id") == Some(id)));
            if let Some(definition) = definition {
                std::mem::swap(definition, &mut result);
            }
        }
        let mut param = ids.generated("DBSPParameter");
        param["type"] = reference(&self.ty)?;
        param["name"] = self.name.into();
        let mut ty = ids.generated("DBSPTypeFunction");
        ty["resultType"] = result;
        ty["parameterTypes"] = Value::Array(vec![self.ty]);
        ty["code"] = "FUNCTION".into();
        ty["mayBeNull"] = false.into();
        let mut closure = match position {
            Some(range) => ids.node("DBSPClosureExpression", range),
            None => ids.generated("DBSPClosureExpression"),
        };
        closure["type"] = ty;
        closure["parameters"] = Value::Array(vec![param]);
        closure["body"] = body;
        Ok(closure)
    }
}
