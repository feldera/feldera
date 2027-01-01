pub mod error;
mod gen2_udf_compiler;
pub mod main;
mod prebuilt;
mod rust_compiler;
mod rustc_diagnostics;
mod sql_compiler;
#[cfg(test)]
#[deny(clippy::disallowed_methods)]
mod test;
mod util;

pub(crate) use sql_compiler::{ProgramValidationRequest, ValidateProgramResponse};
