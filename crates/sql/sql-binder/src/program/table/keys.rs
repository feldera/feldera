//! Check the resolved primary key type before generating the table schema.

use super::super::{diagnostics::StatementDiagnostics, source_origin};
use crate::{Failure, unsupported};
use feldera_sql_rel_model::{
    TypeId, TypeTable,
    relation_metadata::Coordinates,
    type_name::{Spelling, format_type},
    types::TypeKind,
};

pub(super) fn check(
    diagnostics: &mut StatementDiagnostics,
    types: &TypeTable,
    ty: TypeId,
    name: &str,
    nullable: bool,
    lenient: bool,
    range: &Coordinates,
) -> Result<(), Failure> {
    let illegal = matches!(
        types.types[ty.0 as usize].kind,
        TypeKind::Array { .. }
            | TypeKind::Multiset { .. }
            | TypeKind::Map { .. }
            | TypeKind::Row { .. }
            | TypeKind::Variant {}
    );
    if nullable || illegal {
        let ty = format_type(types, ty, Spelling::Compact).map_err(unsupported)?;
        if nullable {
            diagnostics.push(
                "PRIMARY KEY cannot be nullable",
                format!("PRIMARY KEY column '{name}' has type {ty}, which is nullable"),
                source_origin(range),
                lenient,
            );
        }
        if illegal {
            diagnostics.push(
                "Illegal PRIMARY KEY type",
                format!("PRIMARY KEY column '{name}' cannot have type {ty}"),
                source_origin(range),
                false,
            );
        }
    }
    Ok(())
}
