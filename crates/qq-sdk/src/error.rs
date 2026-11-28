use reqwest::StatusCode;
use serde::{Deserialize, Serialize};
use std::time::Duration;

pub type Result<T> = std::result::Result<T, Error>;

#[derive(Debug, Clone, Default, Serialize, Deserialize)]
pub struct ApiErrorBody {
    #[serde(default)]
    pub err_code: Option<i64>,
    #[serde(default)]
    pub code: Option<i64>,
    #[serde(default)]
    pub message: Option<String>,
    #[serde(default)]
    pub trace_id: Option<String>,
}

impl ApiErrorBody {
    /// 返回可用于判定的业务错误码；当响应同时包含 `err_code` 与 `code` 时优先使用非零 `err_code`。
    pub fn effective_code(&self) -> Option<i64> {
        self.err_code
            .filter(|&value| value != 0)
            .or_else(|| self.code.filter(|&value| value != 0))
            .or(self.err_code)
            .or(self.code)
    }
}

#[derive(Debug, Clone)]
pub struct ApiError {
    pub operation: String,
    pub status: StatusCode,
    pub code: Option<i64>,
    pub message: Option<String>,
    pub trace_id: Option<String>,
    pub retry_after: Option<Duration>,
    pub retryable: bool,
    pub body: String,
}

impl std::fmt::Display for ApiError {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        write!(f, "QQ API {} failed with {}", self.operation, self.status)?;
        if let Some(code) = self.code {
            write!(f, " (err_code={code})")?;
        }
        if let Some(message) = &self.message {
            write!(f, ": {message}")?;
        }
        if let Some(trace_id) = &self.trace_id {
            write!(f, " [trace_id={trace_id}]")?;
        }
        Ok(())
    }
}

impl std::error::Error for ApiError {}

#[derive(Debug, thiserror::Error)]
pub enum Error {
    #[error("QQ text stream cancelled")]
    StreamCancelled,
    #[error("QQ text stream deadline exceeded")]
    StreamTimeout,
    #[error("QQ media upload cancelled")]
    UploadCancelled,
    #[error("QQ media upload deadline exceeded")]
    UploadTimeout,
    #[error("QQ transport error during {operation}: {source}")]
    Transport {
        operation: String,
        #[source]
        source: reqwest::Error,
    },
    #[error("QQ protocol error during {operation}: {source}")]
    Protocol {
        operation: String,
        #[source]
        source: serde_json::Error,
    },
    #[error(transparent)]
    Api(Box<ApiError>),
    #[error("QQ validation error: {0}")]
    Validation(String),
    #[error("QQ WebSocket error: {0}")]
    WebSocket(Box<tokio_tungstenite::tungstenite::Error>),
    #[error("QQ Gateway error: {0}")]
    Gateway(String),
    #[error("QQ Gateway closed with code {code}: {reason}")]
    GatewayClosed { code: u16, reason: String },
    #[error("QQ I/O error during {operation}: {source}")]
    Io {
        operation: String,
        #[source]
        source: std::io::Error,
    },
}

impl From<ApiError> for Error {
    fn from(error: ApiError) -> Self {
        Self::Api(Box::new(error))
    }
}

impl From<tokio_tungstenite::tungstenite::Error> for Error {
    fn from(error: tokio_tungstenite::tungstenite::Error) -> Self {
        Self::WebSocket(Box::new(error))
    }
}

impl Error {
    pub fn transport(operation: impl Into<String>, source: reqwest::Error) -> Self {
        Self::Transport {
            operation: operation.into(),
            source,
        }
    }

    pub fn protocol(operation: impl Into<String>, source: serde_json::Error) -> Self {
        Self::Protocol {
            operation: operation.into(),
            source,
        }
    }

    pub fn io(operation: impl Into<String>, source: std::io::Error) -> Self {
        Self::Io {
            operation: operation.into(),
            source,
        }
    }
}

#[cfg(test)]
mod tests {
    use super::ApiErrorBody;

    #[test]
    fn api_error_body_parses_both_code_and_err_code_fields() {
        let parsed: ApiErrorBody = serde_json::from_str(
            r#"{"message":"接口访问源IP不在白名单","code":11298,"err_code":40023002,"trace_id":"trace-1"}"#,
        )
        .expect("should parse response containing both code and err_code");
        assert_eq!(parsed.code, Some(11298));
        assert_eq!(parsed.err_code, Some(40023002));
        assert_eq!(parsed.effective_code(), Some(40023002));
        assert_eq!(parsed.message.as_deref(), Some("接口访问源IP不在白名单"));
        assert_eq!(parsed.trace_id.as_deref(), Some("trace-1"));
    }

    #[test]
    fn api_error_body_prefers_nonzero_code_and_handles_single_field_variants() {
        let code_only: ApiErrorBody =
            serde_json::from_str(r#"{"code":100007,"message":"appid invalid"}"#)
                .expect("should parse code-only response");
        assert_eq!(code_only.effective_code(), Some(100007));

        let err_code_zero: ApiErrorBody = serde_json::from_str(r#"{"code":11298,"err_code":0}"#)
            .expect("should parse zero err_code with nonzero code");
        assert_eq!(err_code_zero.effective_code(), Some(11298));

        let both_zero: ApiErrorBody =
            serde_json::from_str(r#"{"code":0,"err_code":0}"#).expect("should parse zero codes");
        assert_eq!(both_zero.effective_code(), Some(0));
    }
}
