use std::fmt;

use bytes::Bytes;
use hartig_pubsub::SEQ_HEADER;
use hartig_pubsub::types::{MESSAGE_SIZE, Seq, TopicId};
use http::{Method, Request, Response, StatusCode, Uri};

use crate::client::ClientError;
use crate::url::create_url;

/// One topic's URL and pull position.
/// Builds requests and reads responses
pub struct Topic {
    id: TopicId,
    url: String,
    position: Seq,
}

/// Which `from` a pull request asked for, handed back with its response.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct Pull {
    from: Seq,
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

    /// Asks for every message from the current position on.
    pub fn pull_request(&self) -> (Request<Bytes>, Pull) {
        let pull = Pull {
            from: self.position,
        };
        let uri = format!("{}?from={}", self.url, pull.from);
        (self.request(Method::GET, uri, Bytes::new()), pull)
    }

    /// Splits the body into messages and moves the position past them.
    /// A late or repeated response never moves the position back or past `from + count`.
    pub fn on_pull_response(
        &mut self,
        pull: Pull,
        response: Response<Bytes>,
    ) -> Result<Vec<Bytes>, ClientError> {
        if response.status() != StatusCode::OK {
            return Err(ClientError::UnexpectedStatus(response.status()));
        }

        let body = response.into_body();
        if !body.len().is_multiple_of(MESSAGE_SIZE) {
            return Err(ClientError::WrongBodySize(body.len()));
        }

        let messages: Vec<Bytes> = (0..body.len())
            .step_by(MESSAGE_SIZE)
            .map(|start| body.slice(start..start + MESSAGE_SIZE))
            .collect();
        let next = pull.from.saturating_add(messages.len() as Seq);
        self.position = self.position.max(next);
        Ok(messages)
    }

    /// Posts `message`, which must be exactly `MESSAGE_SIZE` bytes.
    pub fn publish_request(&self, message: Bytes) -> Result<Request<Bytes>, ClientError> {
        if message.len() != MESSAGE_SIZE {
            return Err(ClientError::WrongMessageSize(message.len()));
        }
        Ok(self.request(Method::POST, self.url.clone(), message))
    }

    /// Reads the seq the server stored the message at.
    /// A duplicate gets its original seq, so retrying a publish is safe.
    pub fn on_publish_response(&self, response: Response<Bytes>) -> Result<Seq, ClientError> {
        if response.status() != StatusCode::CREATED {
            return Err(ClientError::UnexpectedStatus(response.status()));
        }
        response
            .headers()
            .get(SEQ_HEADER)
            .and_then(|value| value.to_str().ok())
            .and_then(|value| value.parse().ok())
            .ok_or(ClientError::BadSeqHeader)
    }

    fn request(&self, method: Method, uri: String, body: Bytes) -> Request<Bytes> {
        Request::builder()
            .method(method)
            .uri(uri)
            .body(body)
            .expect("the topic URL was checked in Topic::new")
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

    fn response(status: StatusCode, body: Vec<u8>) -> Response<Bytes> {
        Response::builder()
            .status(status)
            .body(Bytes::from(body))
            .unwrap()
    }

    fn message(n: u8) -> Vec<u8> {
        vec![n; MESSAGE_SIZE]
    }

    fn messages(range: std::ops::Range<u8>) -> Vec<u8> {
        range.flat_map(message).collect()
    }

    #[test]
    fn pull_request_asks_from_position() {
        let (request, _) = topic().with_position(5).pull_request();
        assert_eq!(request.method(), Method::GET);
        assert_eq!(
            request.uri().to_string(),
            format!("http://host/pubsub/{}?from=5", "01".repeat(16))
        );
    }

    #[test]
    fn pull_response_is_split_into_messages_and_advances() {
        let mut topic = topic();
        let (_, pull) = topic.pull_request();
        let pulled = topic
            .on_pull_response(pull, response(StatusCode::OK, messages(0..3)))
            .unwrap();
        assert_eq!(pulled, [message(0), message(1), message(2)]);
        assert_eq!(topic.position(), 3);
    }

    #[test]
    fn empty_pull_response_keeps_position() {
        let mut topic = topic().with_position(4);
        let (_, pull) = topic.pull_request();
        let pulled = topic
            .on_pull_response(pull, response(StatusCode::OK, vec![]))
            .unwrap();
        assert!(pulled.is_empty());
        assert_eq!(topic.position(), 4);
    }

    #[test]
    fn late_pull_response_does_not_advance_twice() {
        let mut topic = topic();
        let (_, first) = topic.pull_request();
        let (_, second) = topic.pull_request();
        topic
            .on_pull_response(first, response(StatusCode::OK, messages(0..2)))
            .unwrap();
        topic
            .on_pull_response(second, response(StatusCode::OK, messages(0..2)))
            .unwrap();
        assert_eq!(topic.position(), 2);
    }

    #[test]
    fn pull_rejects_unexpected_status() {
        let mut topic = topic();
        let (_, pull) = topic.pull_request();
        assert!(matches!(
            topic.on_pull_response(pull, response(StatusCode::INTERNAL_SERVER_ERROR, vec![])),
            Err(ClientError::UnexpectedStatus(
                StatusCode::INTERNAL_SERVER_ERROR
            ))
        ));
        assert_eq!(topic.position(), 0);
    }

    #[test]
    fn pull_rejects_partial_message() {
        let mut topic = topic();
        let (_, pull) = topic.pull_request();
        assert!(matches!(
            topic.on_pull_response(pull, response(StatusCode::OK, vec![0; MESSAGE_SIZE + 1])),
            Err(ClientError::WrongBodySize(n)) if n == MESSAGE_SIZE + 1
        ));
        assert_eq!(topic.position(), 0);
    }

    #[test]
    fn publish_request_posts_the_message() {
        let request = topic().publish_request(Bytes::from(message(7))).unwrap();
        assert_eq!(request.method(), Method::POST);
        assert_eq!(
            request.uri().to_string(),
            format!("http://host/pubsub/{}", "01".repeat(16))
        );
        assert_eq!(request.body(), &message(7));
    }

    #[test]
    fn publish_rejects_wrong_size() {
        assert!(matches!(
            topic().publish_request(Bytes::from(vec![0; MESSAGE_SIZE - 1])),
            Err(ClientError::WrongMessageSize(n)) if n == MESSAGE_SIZE - 1
        ));
    }

    #[test]
    fn publish_response_gives_seq() {
        let response = Response::builder()
            .status(StatusCode::CREATED)
            .header(SEQ_HEADER, "4")
            .body(Bytes::new())
            .unwrap();
        assert_eq!(topic().on_publish_response(response).unwrap(), 4);
    }

    #[test]
    fn publish_rejects_unexpected_status() {
        assert!(matches!(
            topic().on_publish_response(response(StatusCode::INTERNAL_SERVER_ERROR, vec![])),
            Err(ClientError::UnexpectedStatus(
                StatusCode::INTERNAL_SERVER_ERROR
            ))
        ));
    }

    #[test]
    fn publish_rejects_missing_seq_header() {
        assert!(matches!(
            topic().on_publish_response(response(StatusCode::CREATED, vec![])),
            Err(ClientError::BadSeqHeader)
        ));
    }
}
