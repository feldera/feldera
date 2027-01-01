//! Transport adapter for Google PubSub

mod input;

#[cfg(any(test, feature = "testing"))]
#[deny(clippy::disallowed_methods)]
pub mod test;

pub use input::PubSubInputEndpoint;
