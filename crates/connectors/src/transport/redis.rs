pub mod output;

#[cfg(test)]
#[deny(clippy::disallowed_methods)]
mod retry_test;

#[cfg(any(test, feature = "testing"))]
#[deny(clippy::disallowed_methods)]
pub mod test;
