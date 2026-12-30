mod datetime;
mod error;
mod input;
mod notice;
pub(crate) mod output;
mod output_macros;
mod prepared_statements;
mod session;
mod tls;

#[cfg(feature = "with-postgres-cdc")]
pub(crate) mod cdc_input;

#[cfg(any(test, feature = "testing"))]
#[deny(clippy::disallowed_methods)]
pub mod test;

pub use input::PostgresInputEndpoint;
pub use output::PostgresOutputEndpoint;

#[cfg(feature = "with-postgres-cdc")]
pub use cdc_input::PostgresCdcInputEndpoint;
