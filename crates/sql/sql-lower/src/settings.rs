//! SQL settings use their own inner-node decoder in the S2 envelope.
use super::{source_table::statement_position, Error};
use feldera_sql_rel_model::{
    diagnostics::WarningPolicy, program::Program, settings::SettingValue, statements::Statement,
};
use serde_json::{json, Value};

pub(super) fn lower(program: &Program) -> Result<(Value, WarningPolicy), Error> {
    let mut settings = Vec::new();
    let mut names = std::collections::HashSet::new();
    let mut policy = WarningPolicy::default();
    for statement in &program.statements {
        let Statement::SetOption {
            name,
            source,
            values,
        } = statement
        else {
            continue;
        };
        if !names.insert(&name.name) {
            return Err(Error("repeated SET needs overwrite handling".into()));
        }
        let value = program
            .setting_value(&name.name, *values)
            .map_err(|e| Error(e.into()))?;
        policy.set(&name.name, value.enabled());
        // SET values are serialized independently of circuit nodes. Each
        // setting owns its literal and its type in that ID namespace.
        let type_id = 2 * settings.len();
        let (class, mut ty, payload) = match value {
            SettingValue::Boolean(v) => (
                "DBSPBoolLiteral".into(),
                json!({"class":"DBSPTypeBool","code":"BOOL"}),
                json!(v),
            ),
            SettingValue::Integer { value, width } => {
                let bits = width.bits();
                (
                    format!("DBSPI{bits}Literal"),
                    json!({"class":"DBSPTypeInteger","width":bits,"signed":true,"code":format!("INT{bits}")}),
                    json!(value),
                )
            }
            SettingValue::String { value, length } => (
                "DBSPStringLiteral".into(),
                json!({"class":"DBSPTypeString","fixed":true,"precision":length,"code":"STRING"}),
                json!(value),
            ),
        };
        ty["id"] = type_id.into();
        ty["mayBeNull"] = false.into();
        let mut literal = json!({"class":class,"id":type_id + 1,"type":ty,"value":payload});
        if matches!(value, SettingValue::String { .. }) {
            literal["charset"] = "UTF-8".into();
        }
        settings
            .push(json!({"name":name.name,"position":statement_position(source),"value":literal}));
    }
    Ok((settings.into(), policy))
}
