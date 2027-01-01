pub(crate) mod health;
mod helpers;
pub(crate) mod metrics;
pub(crate) mod output;
#[cfg(any(test, feature = "testing"))]
#[deny(clippy::disallowed_methods)]
pub mod test;

pub use output::DynamoDBOutputEndpoint;
