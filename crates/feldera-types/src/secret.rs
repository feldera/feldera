//! The [`Secret`] type for credential fields of a connector configuration.

use serde::{Deserialize, Serialize};
use std::fmt;

/// A credential or a secret reference. Debug output hides the value.
/// Serde reads and writes the value as a plain string.
///
/// There is no `Display`: printing a secret with `{}` does not compile.
/// Read the value with [`Secret::expose_secret`], next to the code that
/// needs it.
///
/// ```
/// use feldera_types::secret::Secret;
///
/// let secret = Secret::new("example-token");
/// assert_eq!(format!("{secret:?}"), "[REDACTED]");
/// assert_eq!(secret.expose_secret(), "example-token");
/// ```
///
/// ```compile_fail,E0277
/// use feldera_types::secret::Secret;
///
/// let secret = Secret::new("example-token");
/// format!("{}", secret);
/// ```
#[derive(Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(transparent)]
pub struct Secret(String);

impl Secret {
    /// Wraps a credential or a secret reference.
    pub fn new(value: impl Into<String>) -> Self {
        Self(value.into())
    }

    /// The value. Never log or format the result.
    pub fn expose_secret(&self) -> &str {
        &self.0
    }
}

impl From<String> for Secret {
    fn from(value: String) -> Self {
        Self::new(value)
    }
}

impl From<&str> for Secret {
    fn from(value: &str) -> Self {
        Self::new(value)
    }
}

impl fmt::Debug for Secret {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str("[REDACTED]")
    }
}
