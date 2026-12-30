mod output;
#[cfg(test)]
#[deny(clippy::disallowed_methods)]
pub(crate) mod test;

pub use output::KafkaOutputEndpoint;
