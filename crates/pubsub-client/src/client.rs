use std::fmt;

use crate::topic::Topic;
use crate::transport::{Transport, TransportError};

#[derive(Debug, thiserror::Error)]
pub enum ClientError {
    #[error("transport failed: {0}")]
    Transport(#[from] TransportError),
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
    use bytes::Bytes;
    use hartig_pubsub::types::TopicId;
    use http::{Request, Response};
    use std::sync::Arc;

    struct NoTransport;

    impl Transport for NoTransport {
        async fn send(&self, _request: Request<Bytes>) -> Result<Response<Bytes>, TransportError> {
            unreachable!("no request should be sent")
        }
    }

    fn id(n: u8) -> TopicId {
        TopicId::new([n; 16])
    }

    fn topic(n: u8) -> Topic {
        Topic::new(id(n), "http://host").unwrap()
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
}
