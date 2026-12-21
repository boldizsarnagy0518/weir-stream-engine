use std::fmt;

/// A constructor parameter was outside its valid range.
///
/// Configuration is validated once, at startup, so a running pipeline never has to
/// handle an impossible parameter.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct ParamError {
    /// The parameter's name, as it appears in the configuration.
    pub name: &'static str,
    /// What is wrong with it.
    pub message: String,
}

impl ParamError {
    pub(crate) fn new(name: &'static str, message: impl Into<String>) -> Self {
        Self {
            name,
            message: message.into(),
        }
    }
}

impl fmt::Display for ParamError {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        write!(f, "invalid parameter `{}`: {}", self.name, self.message)
    }
}

impl std::error::Error for ParamError {}
