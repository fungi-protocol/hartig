# pubsub-client

A client for hartig's pub-sub service. It posts and pulls fixed-size
messages on a topic, named by a secret 16-byte `TopicId`.

`Topic` holds one topic's URL and pull position. It builds HTTP requests and
reads the responses, but sends nothing, so it works with any HTTP stack and
without async.

`Client` pairs a `Topic` with a `Transport` you provide, for async callers.
To follow several topics, make one `Client` per topic and share the transport
by reference or `Arc`.

## Implementing `Transport`

A transport using [reqwest](https://docs.rs/reqwest) (`reqwest = "0.13"`):

```rust
use bytes::Bytes;
use http::{Request, Response};
use pubsub_client::{Transport, TransportError};

struct Reqwest(reqwest::Client);

impl Transport for Reqwest {
    async fn send(&self, request: Request<Bytes>) -> Result<Response<Bytes>, TransportError> {
        let failed = |what: &str| TransportError::Other(what.to_owned());
        let request = reqwest::Request::try_from(request).map_err(|_| failed("bad request"))?;

        let response = self.0.execute(request).await.map_err(|err| {
            if err.is_connect() {
                TransportError::Connect("could not connect".to_owned())
            } else if err.is_timeout() {
                TransportError::Timeout("request timed out".to_owned())
            } else {
                failed("request failed")
            }
        })?;

        let mut builder = Response::builder().status(response.status());
        for (name, value) in response.headers() {
            builder = builder.header(name, value);
        }
        let body = response.bytes().await.map_err(|_| failed("could not read body"))?;
        builder.body(body).map_err(|_| failed("bad response"))
    }
}
```


## Usage

This uses the `Reqwest` transport from the example above.

```rust
use hartig_pubsub::types::{MESSAGE_SIZE, TopicId};
use pubsub_client::{Client, Topic};

#[tokio::main]
async fn main() -> Result<(), Box<dyn std::error::Error>> {
    let topic = Topic::new(TopicId::new([0xab; 16]), "http://127.0.0.1:3000/pubsub")?;
    let mut client = Client::new(Reqwest(reqwest::Client::new()), topic);

    let seq = client.publish(vec![7; MESSAGE_SIZE]).await?;
    println!("posted at seq {seq}");

    for message in client.pull().await? {
        println!("got {} bytes", message.len());
    }

    println!("next pull starts at seq {}", client.topic().position());
    Ok(())
}
```

## Without async

`Topic` can be driven by hand: build a request, send it however you like,
and hand the response back. `with_position` resumes from a position saved
earlier.

```rust
use bytes::Bytes;
use hartig_pubsub::types::TopicId;
use http::{Request, Response};
use pubsub_client::{ClientError, Topic};

fn send(request: Request<Bytes>) -> Response<Bytes> {
    todo!("send the request with any HTTP stack")
}

fn main() -> Result<(), ClientError> {
    let mut topic = Topic::new(TopicId::new([0xab; 16]), "http://127.0.0.1:3000/pubsub")?
        .with_position(42);

    let (request, pull) = topic.pull_request();
    let messages = topic.on_pull_response(pull, send(request))?;
    println!("{} new messages, next pull from seq {}", messages.len(), topic.position());
    Ok(())
}
```
