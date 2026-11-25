//! Hartig: composes its services into one app.

use axum::Router;
use hartig_pubsub::store::TopicStore;
use std::sync::Arc;

/// Hartig's full HTTP app: every service mounted at its prefix.
pub fn app<S: TopicStore>(pubsub_store: Arc<S>) -> Router {
    Router::new().nest("/pubsub", hartig_pubsub::router(pubsub_store))
}

#[cfg(test)]
#[allow(clippy::unwrap_used)]
mod tests {
    use super::*;
    use axum::body::Body;
    use axum::http::{Request, StatusCode};
    use hartig_pubsub::memory::MemoryStore;
    use hartig_pubsub::types::MESSAGE_SIZE;
    use tower::ServiceExt;

    fn post(path: &str) -> Request<Body> {
        Request::post(path)
            .body(Body::from(vec![1; MESSAGE_SIZE]))
            .unwrap()
    }

    #[tokio::test]
    async fn pubsub_is_mounted_under_its_prefix() {
        let app = app(Arc::new(MemoryStore::new()));
        let topic = "ab".repeat(16);

        let mounted = app
            .clone()
            .oneshot(post(&format!("/pubsub/{topic}")))
            .await
            .unwrap();
        assert_eq!(mounted.status(), StatusCode::CREATED);

        let unprefixed = app.oneshot(post(&format!("/{topic}"))).await.unwrap();
        assert_eq!(unprefixed.status(), StatusCode::NOT_FOUND);
    }
}
