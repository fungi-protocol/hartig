use std::fmt;

use hartig_pubsub::types::{Seq, TopicId};
use http::Uri;

use crate::client::ClientError;
use crate::url::create_url;

/// One topic's URL and pull position.
/// Builds requests and reads responses
pub struct Topic {
    id: TopicId,
    url: String,
    position: Seq,
}

impl Topic {
    /// Starts reading from seq 0.
    pub fn new(id: TopicId, base_url: &str) -> Result<Self, ClientError> {
        let url = create_url(base_url, &id);
        url.parse::<Uri>().map_err(|_| ClientError::InvalidUrl)?;
        Ok(Self {
            id,
            url,
            position: 0,
        })
    }

    /// Resumes from a position saved earlier.
    pub fn with_position(mut self, position: Seq) -> Self {
        self.position = position;
        self
    }

    pub fn id(&self) -> &TopicId {
        &self.id
    }

    pub fn position(&self) -> Seq {
        self.position
    }
}

impl fmt::Debug for Topic {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("Topic")
            .field("position", &self.position)
            .finish_non_exhaustive()
    }
}

#[cfg(test)]
#[allow(clippy::unwrap_used)]
mod tests {
    use super::*;

    fn topic() -> Topic {
        Topic::new(TopicId::new([1; 16]), "http://host/pubsub").unwrap()
    }

    #[test]
    fn starts_at_zero() {
        assert_eq!(topic().position(), 0);
    }

    #[test]
    fn resumes_from_saved_position() {
        assert_eq!(topic().with_position(5).position(), 5);
    }

    #[test]
    fn rejects_invalid_base_url() {
        assert!(matches!(
            Topic::new(TopicId::new([1; 16]), "http://bad host"),
            Err(ClientError::InvalidUrl)
        ));
    }

    #[test]
    fn debug_hides_topic_id() {
        let secret = TopicId::new([0xab; 16]);
        let topic = Topic::new(secret, "http://host").unwrap();
        assert!(!format!("{topic:?}").contains(&hex::encode(secret.as_bytes())));
    }
}
