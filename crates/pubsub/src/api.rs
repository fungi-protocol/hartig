use axum::{
    Router,
    body::Bytes,
    extract::{DefaultBodyLimit, Path, Query, State},
    http::{HeaderName, HeaderValue, StatusCode, header::CONTENT_TYPE},
    response::{IntoResponse, Response},
    routing::post,
};
use serde::Deserialize;
use std::sync::Arc;

use crate::store::{StoreError, TopicStore};
use crate::types::{MESSAGE_SIZE, ParseTopicIdError, Seq, TopicId};

/// Response header carrying a posted message's position.
const SEQ_HEADER: HeaderName = HeaderName::from_static("hartig-seq");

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

/// What every pub-sub handler returns.
type ApiResult<T> = Result<T, ApiError>;

#[derive(Debug, PartialEq, Eq, Deserialize)]
struct Pull {
    from: Seq,
}

/// The store shared by every request
type SharedStore = Arc<dyn TopicStore>;

/// The pub-sub service's routes, with the store already attached.
pub fn router(store: SharedStore) -> Router {
    Router::new()
        .route("/{topic}", post(post_message).get(get_messages))
        // Bodies over MESSAGE_SIZE get 413
        // Reject request bodies larger than MESSAGE_SIZE before they reach the handler.
        .layer(DefaultBodyLimit::max(MESSAGE_SIZE))
        .with_state(store)
}

/// `POST /{topic}`: append one fixed-size message.
/// A duplicate gets the same response, with its original position.
async fn post_message(
    State(store): State<SharedStore>,
    Path(topic): Path<String>,
    body: Bytes,
) -> ApiResult<Response> {
    let topic: TopicId = topic.parse()?;

    if body.len() != MESSAGE_SIZE {
        return Err(ApiError::WrongSize(body.len()));
    }

    // Blocking call: fine for the in-memory store just for the in-memory store.
    let seq = store.append(&topic, Vec::from(body))?;
    let seq = HeaderValue::from(seq);

    Ok((StatusCode::CREATED, [(SEQ_HEADER, seq)]).into_response())
}

/// `GET /{topic}?from=SEQ`: pull every message from `from` onwards.
/// The body is empty when there is nothing new, or the topic is unknown.
async fn get_messages(
    State(store): State<SharedStore>,
    Path(topic): Path<String>,
    Query(Pull { from }): Query<Pull>,
) -> ApiResult<Response> {
    let topic: TopicId = topic.parse()?;

    let messages = store.read(&topic, from, None)?.messages;

    Ok((
        StatusCode::OK,
        [(CONTENT_TYPE, "application/octet-stream")],
        messages.concat(),
    )
        .into_response())
}

#[cfg(test)]
#[allow(clippy::unwrap_used)]
mod tests {
    use super::*;
    use crate::memory::MemoryStore;
    use axum::body::Body;
    use axum::http::{Request, Uri};
    use http_body_util::BodyExt;
    use tower::ServiceExt;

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
        let response = ApiError::Store(StoreError::Backend("disk full".to_owned())).into_response();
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

    fn post_request(topic: &str, body: Vec<u8>) -> Request<Body> {
        Request::post(format!("/{topic}"))
            .body(Body::from(body))
            .unwrap()
    }

    #[tokio::test]
    async fn post_new_then_duplicate() {
        let app = router(Arc::new(MemoryStore::new()));
        let topic = "ab".repeat(16);
        let message = vec![1; MESSAGE_SIZE];

        let first = app
            .clone()
            .oneshot(post_request(&topic, message.clone()))
            .await
            .unwrap();
        assert_eq!(first.status(), StatusCode::CREATED);
        assert_eq!(first.headers()[SEQ_HEADER], "0");

        let retry = app.oneshot(post_request(&topic, message)).await.unwrap();
        assert_eq!(retry.status(), StatusCode::CREATED);
        assert_eq!(retry.headers()[SEQ_HEADER], "0");
    }
}
