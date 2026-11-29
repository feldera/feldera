//! Only a NULL search value can remove elements of a NULL ARRAY. Keep both
//! argument evaluations in their original order when the key is computed.
use super::{Computed, Operand};
use crate::closure::ExpressionInputs;
use crate::{source_table::Ids, view::reference, Error};
use feldera_sql_ir::TypeKind;
use feldera_sql_rel_model::types::TypeKind as SqlKind;
use serde_json::{json, Value};

fn null_literal(ids: &mut Ids) -> Value {
    let mut literal = ids.generated("DBSPNullLiteral");
    literal["type"] = ids.singleton(TypeKind::Null, "NULL", true);
    literal
}

pub(super) fn lower(
    ids: &mut Ids,
    call: &Computed,
    overload: &str,
    mut array: Value,
    operand: &Operand,
    row: &mut dyn ExpressionInputs,
    nullable_key: bool,
) -> Result<Value, Error> {
    // A discarded literal must never become the defining occurrence of a
    // singleton type. A composite or VARIANT literal lowers to an expression
    // whose null test is part of the generated circuit.
    match operand {
        Operand::Integer(_) => return Ok(array),
        Operand::Literal(value)
            if !matches!(
                value.ty.kind,
                SqlKind::Array { .. }
                    | SqlKind::Map { .. }
                    | SqlKind::Row { .. }
                    | SqlKind::Variant {}
            ) =>
        {
            if value.value.is_null() {
                let null = null_literal(ids);
                return Ok(call.apply(ids, overload, vec![array, null]));
            }
            return Ok(array);
        }
        _ => {}
    }
    let mut key = operand.lower(ids, row)?;
    if key["class"]
        .as_str()
        .is_some_and(|name| name.ends_with("Literal"))
    {
        if key.get("value").is_some() || !nullable_key {
            return Ok(array);
        }
        let null = null_literal(ids);
        return Ok(call.apply(ids, overload, vec![array, null]));
    }
    // Bind the pair before inspecting the key. The NULL branch and the
    // non-NULL branch share the same array, including when it is NULL itself.
    let mut tuple_type = ids.generated("DBSPTypeRawTuple");
    tuple_type["code"] = "RAW_TUPLE".into();
    tuple_type["mayBeNull"] = false.into();
    let array_ref = reference(&array["type"])?;
    let key_ref = reference(&key["type"])?;
    tuple_type["tupFields"] = json!([
        std::mem::replace(&mut array["type"], array_ref.clone()),
        std::mem::replace(&mut key["type"], key_ref.clone())
    ]);
    let tuple_ref = reference(&tuple_type)?;
    let mut pair = ids.generated("DBSPRawTupleExpression");
    pair["type"] = tuple_ref.clone();
    pair["fields"] = json!([array, key]);
    let mut binding = ids.generated("DBSPLetStatement");
    binding["variable"] = "remove_args".into();
    binding["mutable"] = false.into();
    binding["type"] = tuple_type;
    binding["initializer"] = pair;

    let field = |ids: &mut Ids, index: u64, ty: &Value| {
        let mut variable = ids.generated("DBSPVariablePath");
        variable["variable"] = "remove_args".into();
        variable["type"] = tuple_ref.clone();
        let mut field = ids.generated("DBSPFieldExpression");
        field["expression"] = variable;
        field["type"] = ty.clone();
        field["fieldNo"] = index.into();
        field
    };
    let read_array = |ids: &mut Ids| {
        let mut clone = ids.generated("DBSPCloneExpression");
        clone["expression"] = field(ids, 0, &array_ref);
        clone["type"] = array_ref.clone();
        clone
    };
    let mut value = read_array(ids);
    if nullable_key {
        let mut condition = ids.generated("DBSPIsNullExpression");
        condition["expression"] = field(ids, 1, &key_ref);
        let mut boolean = ids.generated("DBSPTypeBool");
        boolean["mayBeNull"] = false.into();
        boolean["code"] = "BOOL".into();
        condition["type"] = boolean;
        let args = vec![read_array(ids), null_literal(ids)];
        let mut empty = call.apply(ids, overload, args);
        let mut branch = ids.node("DBSPIfExpression", &call.position);
        let result_ref = reference(&empty["type"])?;
        branch["type"] = std::mem::replace(&mut empty["type"], result_ref);
        branch["condition"] = condition;
        branch["positive"] = empty;
        branch["negative"] = value;
        value = branch;
    }
    let mut block = ids.generated("DBSPBlockExpression");
    block["type"] = reference(&value["type"])?;
    block["contents"] = json!([binding]);
    block["lastExpression"] = value;
    Ok(block)
}
