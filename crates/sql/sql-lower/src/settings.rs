//! Warning settings use their own inner-node decoder in the S2 envelope.
use super::{source_table::statement_position, Error};
use feldera_sql_rel_model::{diagnostics::WarningPolicy, program::Program, statements::Statement};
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
            .warning_setting(&name.name, *values)
            .map_err(|e| Error(e.into()))?;
        policy.set(&name.name, value);
        // The settings visitor has an independent ID namespace. Each compiled
        // boolean literal owns its type, even when another SET has the same value.
        let type_id = 2 * settings.len();
        settings.push(json!({
            "name": name.name, "position": statement_position(source),
            "value": {"class":"DBSPBoolLiteral", "id":type_id + 1, "value":value,
                "type":{"class":"DBSPTypeBool","id":type_id,"code":"BOOL","mayBeNull":false}}
        }));
    }
    Ok((settings.into(), policy))
}
