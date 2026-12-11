use axum::{
    Router,
    http::StatusCode,
    response::{IntoResponse, Response},
    routing::get,
};

use serde::Deserialize;

use crate::store::StoreError;
use crate::types::{MESSAGE_SIZE, ParseTopicIdError, Seq};

/// Errors the pub-sub handlers return. A missing or invalid `?from=` is rejected by axum before any handler runs, so it never becomes an `ApiError`.
#[derive(Debug, thiserror::Error)]
enum ApiError {
    #[error(transparent)]
    InvalidTopic(#[from] ParseTopicIdError),
    #[error("message must be exactly {MESSAGE_SIZE} bytes, got {0}")]
    WrongSize(usize),
    #[error(transparent)]
    Store(#[from] StoreError),
}

impl IntoResponse for ApiError {
    fn into_response(self) -> Response {
        let status = match &self {
            Self::InvalidTopic(_) | Self::WrongSize(_) => StatusCode::BAD_REQUEST,
            Self::Store(_) => StatusCode::INTERNAL_SERVER_ERROR,
        };

        let body = match self {
            // Backend details are for server logs, not clients.
            Self::Store(_) => "internal error".to_owned(),
            other => other.to_string(),
        };

        (status, body).into_response()
    }
}

/// What every pub-sub handler returns. Errors become responses through `IntoResponse`.
type ApiResult<T> = Result<T, ApiError>;

#[derive(Debug, PartialEq, Eq, Deserialize)]
struct Pull {
    from: Seq,
}

#[cfg(test)]
#[allow(clippy::unwrap_used)]
mod tests {
    use super::*;
    use axum::{extract::Query, http::Uri};
    use http_body_util::BodyExt;

    #[test]
    fn api_errors_map_to_statuses() {
        let cases = [
            (
                ApiError::InvalidTopic(ParseTopicIdError::InvalidHex),
                StatusCode::BAD_REQUEST,
            ),
            (
                ApiError::WrongSize(MESSAGE_SIZE - 1),
                StatusCode::BAD_REQUEST,
            ),
            (ApiError::WrongSize(0), StatusCode::BAD_REQUEST),
            (
                ApiError::WrongSize(MESSAGE_SIZE + 1),
                StatusCode::BAD_REQUEST,
            ),
            (
                ApiError::Store(StoreError::Backend("disk".to_owned())),
                StatusCode::INTERNAL_SERVER_ERROR,
            ),
        ];
        for (error, status) in cases {
            let label = format!("{error:?}");
            assert_eq!(error.into_response().status(), status, "{label}");
        }
    }

    #[tokio::test]
    async fn store_error_body_hides_backend_details() {
        let response =
            ApiError::Store(StoreError::Backend("lock poisoned".to_owned())).into_response();
        let body = response.into_body().collect().await.unwrap().to_bytes();
        assert_eq!(&body[..], b"internal error");
    }

    fn pull(query: &str) -> Option<Pull> {
        let uri: Uri = format!("/topic?{query}").parse().unwrap();
        Query::<Pull>::try_from_uri(&uri)
            .ok()
            .map(|Query(pull)| pull)
    }

    #[test]
    fn from_is_the_first_seq_to_return() {
        assert_eq!(pull("from=0"), Some(Pull { from: 0 }));
        assert_eq!(pull("from=5"), Some(Pull { from: 5 }));
        assert_eq!(
            pull(&format!("from={}", Seq::MAX)),
            Some(Pull { from: Seq::MAX })
        );
    }

    #[test]
    fn rejects_missing_or_invalid_from() {
        let too_big = format!("from={}", "9".repeat(20));
        for query in [
            "",
            "from=",
            "from=abc",
            "from=-1",
            "start=0",
            too_big.as_str(),
        ] {
            assert_eq!(pull(query), None, "{query}");
        }
    }
}
