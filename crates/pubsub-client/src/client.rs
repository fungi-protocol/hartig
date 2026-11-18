use std::fmt;

use bytes::Bytes;
use hartig_pubsub::types::{MESSAGE_SIZE, Seq};
use http::StatusCode;

use crate::topic::Topic;
use crate::transport::{Transport, TransportError};

#[derive(Debug, thiserror::Error)]
pub enum ClientError {
    #[error("transport failed: {0}")]
    Transport(#[from] TransportError),
    #[error("message must be {size} bytes, got {0}", size = MESSAGE_SIZE)]
    WrongMessageSize(usize),
    #[error("unexpected status {0}")]
    UnexpectedStatus(StatusCode),
    #[error("body holds {0} bytes, not a whole number of {size}-byte messages", size = MESSAGE_SIZE)]
    WrongBodySize(usize),
    #[error("missing or malformed position header")]
    BadSeqHeader,
    #[error("base URL is not a valid URL")]
    InvalidUrl,
}

/// Posts and pulls fixed-size messages on one topic, sending through a `Transport`.
/// Several clients can share a transport through `&T` or `Arc<T>`.
pub struct Client<T: Transport> {
    transport: T,
    topic: Topic,
}

impl<T: Transport> Client<T> {
    pub fn new(transport: T, topic: Topic) -> Self {
        Self { transport, topic }
    }

    pub fn topic(&self) -> &Topic {
        &self.topic
    }

    /// Fetches new messages from the pubsub server since the last pull.
    pub async fn pull(&mut self) -> Result<Vec<Bytes>, ClientError> {
        let (request, pull) = self.topic.pull_request();
        let response = self.transport.send(request).await?;
        self.topic.on_pull_response(pull, response)
    }

    /// Posts `message` and returns its seq.
    /// Posting the same message again stores nothing and returns the same seq, so it is safe to retry.
    pub async fn publish(&self, message: impl Into<Bytes>) -> Result<Seq, ClientError> {
        let request = self.topic.publish_request(message.into())?;
        let response = self.transport.send(request).await?;
        self.topic.on_publish_response(response)
    }
}

/// Leaves out the transport, and the topic shows only its position.
impl<T: Transport> fmt::Debug for Client<T> {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("Client")
            .field("topic", &self.topic)
            .finish_non_exhaustive()
    }
}

#[cfg(test)]
#[allow(clippy::unwrap_used)]
mod tests {
    use super::*;
    use axum::Router;
    use axum::body::Body;
    use hartig_pubsub::memory::MemoryStore;
    use hartig_pubsub::types::{MESSAGE_SIZE, TopicId};
    use http::{Request, Response, StatusCode};
    use http_body_util::BodyExt;
    use std::sync::Arc;
    use tower::ServiceExt;

    struct NoTransport;

    impl Transport for NoTransport {
        async fn send(&self, _request: Request<Bytes>) -> Result<Response<Bytes>, TransportError> {
            unreachable!("no request should be sent")
        }
    }

    /// Sends requests straight into the real router, with no network.
    struct InProcess(Router);

    impl Transport for InProcess {
        async fn send(&self, request: Request<Bytes>) -> Result<Response<Bytes>, TransportError> {
            let response = self
                .0
                .clone()
                .oneshot(request.map(Body::from))
                .await
                .unwrap();
            let (parts, body) = response.into_parts();
            let body = body.collect().await.unwrap().to_bytes();
            Ok(Response::from_parts(parts, body))
        }
    }

    /// Fails every request as if the server were unreachable.
    struct Unreachable;

    impl Transport for Unreachable {
        async fn send(&self, _request: Request<Bytes>) -> Result<Response<Bytes>, TransportError> {
            Err(TransportError::Connect("unreachable".to_owned()))
        }
    }

    fn id(n: u8) -> TopicId {
        TopicId::new([n; 16])
    }

    fn topic(n: u8) -> Topic {
        Topic::new(id(n), "http://host").unwrap()
    }

    /// A valid message filled with `n`, so tests can tell messages apart.
    fn message(n: u8) -> Vec<u8> {
        vec![n; MESSAGE_SIZE]
    }

    fn server() -> (Router, InProcess) {
        let app = hartig_pubsub::router(Arc::new(MemoryStore::new()));
        (app.clone(), InProcess(app))
    }

    /// Posts to the router directly, bypassing the client.
    async fn post(app: &Router, topic: &TopicId, body: Vec<u8>) {
        let request = Request::post(format!("/{}", hex::encode(topic.as_bytes())))
            .body(Body::from(body))
            .unwrap();
        let response = app.clone().oneshot(request).await.unwrap();
        assert_eq!(response.status(), StatusCode::CREATED);
    }

    #[test]
    fn clients_can_share_a_transport() {
        let transport = NoTransport;
        let first = Client::new(&transport, topic(1));
        let second = Client::new(&transport, topic(2));
        assert_eq!(first.topic().id(), &id(1));
        assert_eq!(second.topic().id(), &id(2));

        let shared = Arc::new(NoTransport);
        let third = Client::new(Arc::clone(&shared), topic(3));
        let fourth = Client::new(shared, topic(4));
        assert_eq!(third.topic().id(), &id(3));
        assert_eq!(fourth.topic().id(), &id(4));
    }

    #[test]
    fn debug_hides_topic_id() {
        let client = Client::new(NoTransport, topic(0xab));
        assert!(!format!("{client:?}").contains(&"ab".repeat(16)));
    }

    #[tokio::test]
    async fn pull_returns_messages_in_order_then_nothing() {
        let (app, transport) = server();
        let mut client = Client::new(transport, topic(1));
        for n in 0..3 {
            post(&app, &id(1), message(n)).await;
        }

        let pulled = client.pull().await.unwrap();
        assert_eq!(pulled, [message(0), message(1), message(2)]);
        assert_eq!(client.topic().position(), 3);
        assert!(client.pull().await.unwrap().is_empty());
    }

    #[tokio::test]
    async fn pull_returns_only_new_messages() {
        let (app, transport) = server();
        let mut client = Client::new(transport, topic(1));
        post(&app, &id(1), message(0)).await;
        client.pull().await.unwrap();

        post(&app, &id(1), message(1)).await;
        post(&app, &id(1), message(2)).await;
        assert_eq!(client.pull().await.unwrap(), [message(1), message(2)]);
    }

    #[tokio::test]
    async fn clients_sharing_a_transport_read_only_their_own_topic() {
        let (app, transport) = server();
        let mut first = Client::new(&transport, topic(1));
        let mut second = Client::new(&transport, topic(2));
        post(&app, &id(1), message(1)).await;
        post(&app, &id(2), message(2)).await;

        assert_eq!(first.pull().await.unwrap(), [message(1)]);
        assert_eq!(second.pull().await.unwrap(), [message(2)]);
    }

    #[tokio::test]
    async fn pull_reports_transport_failure_and_keeps_position() {
        let mut client = Client::new(Unreachable, topic(1));
        assert!(matches!(
            client.pull().await,
            Err(ClientError::Transport(TransportError::Connect(_)))
        ));
        assert_eq!(client.topic().position(), 0);
    }

    #[tokio::test]
    async fn publish_rejects_wrong_size_without_sending() {
        let client = Client::new(NoTransport, topic(1));
        assert!(matches!(
            client.publish(vec![0; MESSAGE_SIZE - 1]).await,
            Err(ClientError::WrongMessageSize(n)) if n == MESSAGE_SIZE - 1
        ));
    }

    #[tokio::test]
    async fn published_messages_can_be_pulled() {
        let (_, transport) = server();
        let mut client = Client::new(transport, topic(1));

        assert_eq!(client.publish(message(0)).await.unwrap(), 0);
        assert_eq!(client.publish(message(1)).await.unwrap(), 1);
        assert_eq!(client.pull().await.unwrap(), [message(0), message(1)]);
    }

    #[tokio::test]
    async fn publishing_twice_returns_same_seq() {
        let (_, transport) = server();
        let mut client = Client::new(transport, topic(1));

        assert_eq!(client.publish(message(7)).await.unwrap(), 0);
        assert_eq!(client.publish(message(7)).await.unwrap(), 0);
        assert_eq!(client.pull().await.unwrap(), [message(7)]);
    }
}
