//! Redacted secret wrapper preventing accidental logging of credentials.

use std::convert::Infallible;
use std::fmt;
use std::str::FromStr;

use serde::{Deserialize, Serialize};

/// Opaque credential string that always renders as `[REDACTED]` in `Debug` and `Display`.
#[derive(Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(transparent)]
pub struct SecretToken(String);

impl SecretToken {
    /// Creates a new redacted token wrapper from raw credential text.
    #[must_use]
    pub fn new(raw: impl Into<String>) -> Self {
        Self(raw.into())
    }

    /// Explicitly exposes the raw secret value for cryptographic hashing or wire transmission.
    #[must_use]
    pub fn expose(&self) -> &str {
        &self.0
    }

    /// Returns `true` when the underlying token string is empty.
    #[must_use]
    pub fn is_empty(&self) -> bool {
        self.0.is_empty()
    }
}

impl From<String> for SecretToken {
    fn from(value: String) -> Self {
        Self(value)
    }
}

impl From<&str> for SecretToken {
    fn from(value: &str) -> Self {
        Self(value.to_owned())
    }
}

impl FromStr for SecretToken {
    type Err = Infallible;

    fn from_str(s: &str) -> Result<Self, Self::Err> {
        Ok(Self(s.to_owned()))
    }
}

impl fmt::Debug for SecretToken {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str("SecretToken([REDACTED])")
    }
}

impl fmt::Display for SecretToken {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str("[REDACTED]")
    }
}

#[cfg(test)]
mod tests {
    use super::SecretToken;

    #[test]
    fn secret_token_redacts_debug_and_display() {
        let token = SecretToken::new("dnx_h_admin_supersecretvalue");
        let debug_str = format!("{token:?}");
        let display_str = format!("{token}");

        assert!(!debug_str.contains("supersecretvalue"));
        assert!(!display_str.contains("supersecretvalue"));
        assert_eq!(debug_str, "SecretToken([REDACTED])");
        assert_eq!(display_str, "[REDACTED]");
        assert_eq!(token.expose(), "dnx_h_admin_supersecretvalue");
    }
}
