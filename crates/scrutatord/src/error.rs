//! 对外接口的错误：`{"error": {"code": "...", "message": "..."}}` 加 HTTP 状态码。

use axum::http::StatusCode;
use axum::response::{IntoResponse, Response};
use axum::Json;
use scrutator_proto::WorkerError;

#[derive(Debug, thiserror::Error)]
#[error("{code}: {message}")]
pub struct ApiError {
    pub status: StatusCode,
    pub code: &'static str,
    pub message: String,
}

impl ApiError {
    pub fn new(status: StatusCode, code: &'static str, message: impl Into<String>) -> Self {
        ApiError { status, code, message: message.into() }
    }
    pub fn bad_request(m: impl Into<String>) -> Self {
        Self::new(StatusCode::BAD_REQUEST, "bad_request", m)
    }
    pub fn not_found(m: impl Into<String>) -> Self {
        Self::new(StatusCode::NOT_FOUND, "not_found", m)
    }
    pub fn busy(m: impl Into<String>) -> Self {
        Self::new(StatusCode::CONFLICT, "busy", m)
    }
    pub fn limit(m: impl Into<String>) -> Self {
        Self::new(StatusCode::SERVICE_UNAVAILABLE, "limit", m)
    }
    pub fn not_implemented(m: impl Into<String>) -> Self {
        Self::new(StatusCode::NOT_IMPLEMENTED, "not_implemented", m)
    }
    pub fn internal(m: impl Into<String>) -> Self {
        Self::new(StatusCode::INTERNAL_SERVER_ERROR, "internal", m)
    }
    pub fn source(m: impl Into<String>) -> Self {
        Self::new(StatusCode::BAD_GATEWAY, "source", m)
    }
}

impl From<WorkerError> for ApiError {
    fn from(e: WorkerError) -> Self {
        let (status, code) = match e.code.as_str() {
            "not_found" => (StatusCode::NOT_FOUND, "not_found"),
            "invalid" => (StatusCode::BAD_REQUEST, "bad_request"),
            "unsupported" => (StatusCode::UNPROCESSABLE_ENTITY, "unsupported"),
            "cancelled" => (StatusCode::CONFLICT, "cancelled"),
            _ => (StatusCode::BAD_GATEWAY, "worker"),
        };
        ApiError::new(status, code, e.message)
    }
}

impl IntoResponse for ApiError {
    fn into_response(self) -> Response {
        let body = serde_json::json!({ "error": { "code": self.code, "message": self.message } });
        (self.status, Json(body)).into_response()
    }
}

pub type ApiResult<T> = Result<T, ApiError>;
