use crate::Error;
use feldera_sql_rel_model::{TypeId, TypeTable};

pub(crate) use feldera_sql_rel_model::type_name::Spelling;

pub(crate) fn render(types: &TypeTable, id: TypeId) -> Result<String, Error> {
    format_type(types, id, Spelling::Compact)
}

pub(crate) fn format_type(
    types: &TypeTable,
    id: TypeId,
    spelling: Spelling,
) -> Result<String, Error> {
    feldera_sql_rel_model::type_name::format_type(types, id, spelling)
        .map_err(|message| Error(message.into()))
}
