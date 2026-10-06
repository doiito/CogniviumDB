use std::fmt;

#[derive(Debug)]
pub struct AppError {
    code: String,
    message: String,
}

pub type Result<T> = std::result::Result<T, AppError>;

impl AppError {
    pub fn new(code: impl Into<String>, message: impl Into<String>) -> Self {
        Self {
            code: code.into(),
            message: message.into(),
        }
    }

    pub fn invalid(message: impl Into<String>) -> Self {
        Self::new("SOAK_COMMAND_INVALID", message)
    }

    pub fn corrupt(message: impl Into<String>) -> Self {
        Self::new("SOAK_COMMAND_CORRUPT", message)
    }

    pub fn limit(message: impl Into<String>) -> Self {
        Self::new("SOAK_COMMAND_LIMIT", message)
    }
}

impl fmt::Display for AppError {
    fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        write!(formatter, "{}: {}", self.code, self.message)
    }
}

impl std::error::Error for AppError {}

impl From<std::io::Error> for AppError {
    fn from(error: std::io::Error) -> Self {
        Self::new("SOAK_COMMAND_IO", error.to_string())
    }
}

impl From<serde_json::Error> for AppError {
    fn from(error: serde_json::Error) -> Self {
        Self::new("SOAK_COMMAND_JSON", error.to_string())
    }
}

impl From<cognivium_common::StableError> for AppError {
    fn from(error: cognivium_common::StableError) -> Self {
        Self::new(error.code, error.message)
    }
}

impl From<AppError> for cognivium_common::StableError {
    fn from(error: AppError) -> Self {
        Self::new(error.code, error.message)
    }
}

impl From<cogniviumdb::Error> for AppError {
    fn from(error: cogniviumdb::Error) -> Self {
        Self::new("SOAK_DATABASE", error.to_string())
    }
}
