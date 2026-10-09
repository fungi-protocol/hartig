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
pub const SEQ_HEADER: HeaderName = HeaderName::from_static("hartig-seq");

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

    fn new_app() -> Router {
        router(Arc::new(MemoryStore::new()))
    }

    fn topic(n: u8) -> String {
        hex::encode([n; 16])
    }

    fn message(n: u8) -> Vec<u8> {
        vec![n; MESSAGE_SIZE]
    }

    async fn post(app: &Router, topic: &str, body: Vec<u8>) -> Response {
        app.clone()
            .oneshot(post_request(topic, body))
            .await
            .unwrap()
    }

    async fn get(app: &Router, topic: &str, query: &str) -> Response {
        let request = Request::get(format!("/{topic}?{query}"))
            .body(Body::empty())
            .unwrap();
        app.clone().oneshot(request).await.unwrap()
    }

    async fn body_of(response: Response) -> Vec<u8> {
        response
            .into_body()
            .collect()
            .await
            .unwrap()
            .to_bytes()
            .to_vec()
    }

    /// Posts messages `0..count` to `topic`.
    async fn post_messages(app: &Router, topic: &str, count: u8) {
        for n in 0..count {
            let response = post(app, topic, message(n)).await;
            assert_eq!(response.status(), StatusCode::CREATED);
            assert_eq!(response.headers()[SEQ_HEADER], n.to_string());
        }
    }

    /// The bytes of messages `from..to` back to back, as a pull body should hold them.
    fn messages_between(from: u8, to: u8) -> Vec<u8> {
        (from..to).flat_map(message).collect()
    }

    #[tokio::test]
    async fn post_rejects_wrong_size() {
        let app = new_app();
        let t = topic(1);

        let short = post(&app, &t, vec![1; 10]).await;
        assert_eq!(short.status(), StatusCode::BAD_REQUEST);
        let expected = format!("message must be exactly {MESSAGE_SIZE} bytes, got 10");
        assert_eq!(body_of(short).await, expected.as_bytes());

        let empty = post(&app, &t, vec![]).await;
        assert_eq!(empty.status(), StatusCode::BAD_REQUEST);

        let long = post(&app, &t, vec![1; MESSAGE_SIZE + 1]).await;
        assert_eq!(long.status(), StatusCode::PAYLOAD_TOO_LARGE);

        // Nothing was stored by any of them.
        let after = get(&app, &t, "from=0").await;
        assert_eq!(after.status(), StatusCode::OK);
        assert!(body_of(after).await.is_empty());
    }

    #[tokio::test]
    async fn post_rejects_invalid_topic() {
        let app = new_app();
        let non_hex = "zz".repeat(16);
        let too_short = "ab".repeat(15);
        for t in ["abc", too_short.as_str(), non_hex.as_str()] {
            let response = post(&app, t, message(1)).await;
            assert_eq!(response.status(), StatusCode::BAD_REQUEST, "{t}");
        }
    }

    #[tokio::test]
    async fn pull_everything() {
        let app = new_app();
        let t = topic(1);
        post_messages(&app, &t, 3).await;

        let response = get(&app, &t, "from=0").await;
        assert_eq!(response.status(), StatusCode::OK);
        assert_eq!(response.headers()[CONTENT_TYPE], "application/octet-stream");
        assert_eq!(body_of(response).await, messages_between(0, 3));
    }

    #[tokio::test]
    async fn pull_from_middle_returns_only_newer() {
        let app = new_app();
        let t = topic(1);
        post_messages(&app, &t, 3).await;

        let response = get(&app, &t, "from=1").await;
        assert_eq!(response.status(), StatusCode::OK);
        assert_eq!(body_of(response).await, messages_between(1, 3));
    }

    #[tokio::test]
    async fn pull_at_or_past_end_is_empty() {
        let app = new_app();
        let t = topic(1);
        post_messages(&app, &t, 3).await;

        for query in ["from=3", "from=100"] {
            let response = get(&app, &t, query).await;
            assert_eq!(response.status(), StatusCode::OK, "{query}");
            assert!(body_of(response).await.is_empty(), "{query}");
        }
    }

    #[tokio::test]
    async fn pull_unknown_topic_is_empty() {
        let app = new_app();
        let response = get(&app, &topic(9), "from=0").await;
        assert_eq!(response.status(), StatusCode::OK);
        assert!(body_of(response).await.is_empty());
    }

    #[tokio::test]
    async fn pull_rejects_missing_or_invalid_from() {
        let app = new_app();
        let t = topic(1);
        post_messages(&app, &t, 3).await;

        for query in ["", "from=", "from=abc", "from=-1", "start=0"] {
            let response = get(&app, &t, query).await;
            assert_eq!(response.status(), StatusCode::BAD_REQUEST, "{query}");
        }
    }

    #[tokio::test]
    async fn offline_client_catches_up_in_one_request() {
        let app = new_app();
        let t = topic(1);

        // Alice has read the first two messages, so her cursor is at 2.
        post_messages(&app, &t, 2).await;
        let first_read = get(&app, &t, "from=0").await;
        assert_eq!(body_of(first_read).await, messages_between(0, 2));

        // Four more arrive while she's offline.
        for n in 2..6 {
            assert_eq!(
                post(&app, &t, message(n)).await.status(),
                StatusCode::CREATED
            );
        }

        // One request from her cursor returns exactly the four she missed.
        let catch_up = get(&app, &t, "from=2").await;
        assert_eq!(catch_up.status(), StatusCode::OK);
        let body = body_of(catch_up).await;
        assert_eq!(body.len(), 4 * MESSAGE_SIZE);
        assert_eq!(body, messages_between(2, 6));

        // Her cursor is now 6, and the next pull says nothing new.
        let again = get(&app, &t, "from=6").await;
        assert_eq!(again.status(), StatusCode::OK);
        assert!(body_of(again).await.is_empty());
    }
}
