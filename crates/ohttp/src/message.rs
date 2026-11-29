//! Binary HTTP (RFC 9292) encoding and decoding, with zero padding
//! (RFC 9292 §3.8). Callers enforce input size limits.

use std::io::Cursor;

use http::{HeaderMap, Request, Response, Uri};

#[derive(Debug, thiserror::Error)]
pub enum MessageError {
    #[error("malformed BHTTP: {0}")]
    Bhttp(#[from] bhttp::Error),
    #[error("invalid HTTP message: {0}")]
    Http(#[from] http::Error),
    #[error("message is longer than the padded length")]
    TooLarge,
    #[error("padding after the BHTTP message is not all zero")]
    Padding,
    #[error("wrong message kind, CONNECT, or trailers or informational responses present")]
    Unsupported,
    #[error("invalid request target")]
    Target,
}

/// Zero-pad `message` to `len` bytes, or return an error if it is already larger.
pub fn pad(mut message: Vec<u8>, len: usize) -> Result<Vec<u8>, MessageError> {
    if message.len() > len {
        return Err(MessageError::TooLarge);
    }
    message.resize(len, 0);
    Ok(message)
}

/// Parse a padded BHTTP request in either framing mode.
pub fn decode_request(plaintext: &[u8]) -> Result<Request<Vec<u8>>, MessageError> {
    let message = read_padded(plaintext)?;
    let control = message.control();
    // bhttp's binary decoder accepts CONNECT, which has no target resource here.
    if !control.is_request() || control.method() == Some(&b"CONNECT"[..]) {
        return Err(MessageError::Unsupported);
    }

    // Every non-CONNECT request carries a scheme and a `/` path without a
    // fragment (no asterisk-form), and its authority has no userinfo
    // (RFC 9113 §8.3.1) and only a numeric port (RFC 3986 §3.2.3), which
    // `http` does not check.
    let scheme = control.scheme().unwrap_or_default();
    let path = control.path().unwrap_or_default();
    let authority = control.authority().unwrap_or_default();
    if scheme.is_empty()
        || !path.starts_with(b"/")
        || path.contains(&b'#')
        || authority.contains(&b'@')
        || !port_is_numeric(authority)
    {
        return Err(MessageError::Target);
    }
    let mut target = Uri::builder();
    // Without an authority, keep only the origin-form path.
    if !authority.is_empty() {
        target = target.scheme(scheme).authority(authority);
    }
    let request = Request::builder()
        .method(control.method().unwrap_or_default())
        .uri(target.path_and_query(path).build()?);
    let request = message
        .header()
        .iter()
        .fold(request, |b, f| b.header(f.name(), f.value()));
    // Invalid methods and field names or values surface here.
    let request = request.body(message.content().to_vec())?;
    if host_conflicts(&request) {
        return Err(MessageError::Target);
    }
    Ok(request)
}

/// Encode a response as unpadded known-length BHTTP, rejecting 1xx statuses.
pub fn encode_response(response: &Response<Vec<u8>>) -> Result<Vec<u8>, MessageError> {
    if response.status().is_informational() {
        return Err(MessageError::Unsupported);
    }
    let status = bhttp::StatusCode::try_from(response.status().as_u16())?;
    write_known_length(
        bhttp::Message::response(status),
        response.headers(),
        response.body(),
    )
}

/// Encode a request as unpadded known-length BHTTP, defaulting the scheme to
/// `https` and rejecting CONNECT, userinfo, a non-numeric or empty port, and a
/// conflicting `Host` (RFC 9113 §8.3.1).
pub fn encode_request(request: &Request<Vec<u8>>) -> Result<Vec<u8>, MessageError> {
    if request.method() == http::Method::CONNECT {
        return Err(MessageError::Unsupported);
    }
    let uri = request.uri();
    let authority = uri.authority().map(|a| a.as_str()).unwrap_or("");
    if authority.contains('@') || !port_is_numeric(authority.as_bytes()) || host_conflicts(request)
    {
        return Err(MessageError::Target);
    }
    // `:path` is never empty (RFC 9113 §8.3.1), but `path()` is for an
    // authority-form URI such as `x`.
    let path = match uri.path() {
        "" => "/",
        path => path,
    };
    let path = match uri.query() {
        Some(query) => format!("{path}?{query}"),
        None => path.to_owned(),
    };
    let message = bhttp::Message::request(
        request.method().as_str().into(),
        uri.scheme_str().unwrap_or("https").into(),
        authority.into(),
        path.into_bytes(),
    );
    write_known_length(message, request.headers(), request.body())
}

/// Parse a padded BHTTP response plaintext (client side).
pub fn decode_response(plaintext: &[u8]) -> Result<Response<Vec<u8>>, MessageError> {
    let message = read_padded(plaintext)?;
    let status = message
        .control()
        .status()
        .ok_or(MessageError::Unsupported)?;
    let response = Response::builder().status(status.code());
    let response = message
        .header()
        .iter()
        .fold(response, |b, f| b.header(f.name(), f.value()));
    Ok(response.body(message.content().to_vec())?)
}

/// Whether a `Host` field names a different authority than the URI, which takes
/// precedence (RFC 9113 §8.3.1).
fn host_conflicts(request: &Request<Vec<u8>>) -> bool {
    request.uri().authority().is_some_and(|authority| {
        request
            .headers()
            .get_all(http::header::HOST)
            .iter()
            .any(|host| {
                !host
                    .as_bytes()
                    .eq_ignore_ascii_case(authority.as_str().as_bytes())
            })
    })
}

/// Whether the port after the host (and any IPv6 literal), if present, is one
/// or more digits. An empty port is rejected so each authority has one spelling.
fn port_is_numeric(authority: &[u8]) -> bool {
    let host_port = authority.rsplit(|&b| b == b']').next().unwrap_or_default();
    host_port.iter().rposition(|&b| b == b':').is_none_or(|i| {
        let port = host_port.get(i + 1..).unwrap_or_default();
        !port.is_empty() && port.iter().all(u8::is_ascii_digit)
    })
}

/// Read one message, rejecting nonzero padding, trailers, and informational responses.
fn read_padded(plaintext: &[u8]) -> Result<bhttp::Message, MessageError> {
    let mut cursor = Cursor::new(plaintext);
    let message = bhttp::Message::read_bhttp(&mut cursor)?;
    let end = usize::try_from(cursor.position()).map_err(|_| MessageError::Padding)?;
    if plaintext
        .get(end..)
        .unwrap_or_default()
        .iter()
        .any(|&b| b != 0)
    {
        return Err(MessageError::Padding);
    }
    if !message.trailer().is_empty() || !message.informational().is_empty() {
        return Err(MessageError::Unsupported);
    }
    Ok(message)
}

fn write_known_length(
    mut message: bhttp::Message,
    headers: &HeaderMap,
    body: &[u8],
) -> Result<Vec<u8>, MessageError> {
    for (name, value) in headers {
        message.put_header(name.as_str(), value.as_bytes());
    }
    message.write_content(body);
    let mut out = Vec::new();
    message.write_bhttp(bhttp::Mode::KnownLength, &mut out)?;
    Ok(out)
}

#[cfg(test)]
mod tests {
    use super::*;
    use http::Method;

    fn sample_request() -> Request<Vec<u8>> {
        Request::builder()
            .method(Method::POST)
            .uri("https://gateway.example/mailbox/abc?x=1")
            .header("content-type", "application/octet-stream")
            .body(b"payload".to_vec())
            .expect("valid request")
    }

    #[test]
    fn pad_fills_with_zeros_and_rejects_overflow() {
        assert_eq!(pad(vec![1, 2, 3], 6).expect("fits"), [1, 2, 3, 0, 0, 0]);
        assert!(matches!(pad(vec![0; 9], 8), Err(MessageError::TooLarge)));
    }

    #[test]
    fn request_round_trip_with_padding() {
        let padded = pad(encode_request(&sample_request()).expect("encode"), 512).expect("fits");
        let decoded = decode_request(&padded).expect("decode");
        assert_eq!(decoded.method(), Method::POST);
        assert_eq!(decoded.uri(), "https://gateway.example/mailbox/abc?x=1");
        assert_eq!(
            decoded.headers()["content-type"],
            "application/octet-stream"
        );
        assert_eq!(decoded.body(), b"payload");
    }

    #[test]
    fn origin_form_target() {
        let message = bhttp::Message::request(
            b"GET".to_vec(),
            b"https".to_vec(),
            Vec::new(),
            b"/k".to_vec(),
        );
        let mut out = Vec::new();
        message
            .write_bhttp(bhttp::Mode::KnownLength, &mut out)
            .expect("write");
        assert_eq!(decode_request(&out).expect("decode").uri(), "/k");
    }

    #[test]
    fn indeterminate_length_request() {
        let message = bhttp::Message::request(
            b"GET".to_vec(),
            b"https".to_vec(),
            b"a.example".to_vec(),
            b"/".to_vec(),
        );
        let mut out = Vec::new();
        message
            .write_bhttp(bhttp::Mode::IndeterminateLength, &mut out)
            .expect("write");
        let padded = pad(out, 64).expect("fits");
        assert_eq!(
            decode_request(&padded).expect("decode").method(),
            Method::GET
        );
    }

    #[test]
    fn nonzero_padding_is_rejected() {
        let mut padded =
            pad(encode_request(&sample_request()).expect("encode"), 512).expect("fits");
        if let Some(last) = padded.last_mut() {
            *last = 1;
        }
        assert!(matches!(
            decode_request(&padded),
            Err(MessageError::Padding)
        ));
    }

    #[test]
    fn userinfo_is_rejected() {
        let request = Request::builder()
            .uri("https://user:pass@a.example/x")
            .body(Vec::new())
            .expect("valid request");
        assert!(matches!(
            encode_request(&request),
            Err(MessageError::Target)
        ));
        let empty_port = Request::builder()
            .uri("https://a.example:/x")
            .body(Vec::new())
            .expect("valid request");
        assert!(matches!(
            encode_request(&empty_port),
            Err(MessageError::Target)
        ));

        let message = bhttp::Message::request(
            b"GET".to_vec(),
            b"https".to_vec(),
            b"user:pass@a.example".to_vec(),
            b"/x".to_vec(),
        );
        let mut out = Vec::new();
        message
            .write_bhttp(bhttp::Mode::KnownLength, &mut out)
            .expect("write");
        assert!(matches!(decode_request(&out), Err(MessageError::Target)));
    }

    #[test]
    fn response_is_not_a_request() {
        let encoded = encode_response(&Response::new(Vec::new())).expect("encode");
        assert!(matches!(
            decode_request(&encoded),
            Err(MessageError::Unsupported)
        ));
    }

    #[test]
    fn connect_is_rejected() {
        let message = bhttp::Message::request(
            b"CONNECT".to_vec(),
            b"https".to_vec(),
            b"a.example:443".to_vec(),
            b"/".to_vec(),
        );
        let mut out = Vec::new();
        message
            .write_bhttp(bhttp::Mode::KnownLength, &mut out)
            .expect("write");
        assert!(matches!(
            decode_request(&out),
            Err(MessageError::Unsupported)
        ));

        let request = Request::builder()
            .method(Method::CONNECT)
            .uri("https://a.example:443/")
            .body(Vec::new())
            .expect("valid request");
        assert!(matches!(
            encode_request(&request),
            Err(MessageError::Unsupported)
        ));
    }

    #[test]
    fn informational_response_is_rejected() {
        let response = Response::builder()
            .status(103)
            .body(Vec::new())
            .expect("valid");
        assert!(matches!(
            encode_response(&response),
            Err(MessageError::Unsupported)
        ));
    }

    #[test]
    fn response_round_trip() {
        let response = Response::builder()
            .status(404)
            .header("x-a", "b")
            .body(b"nope".to_vec())
            .expect("valid");
        let padded = pad(encode_response(&response).expect("encode"), 256).expect("fits");
        let decoded = decode_response(&padded).expect("decode");
        assert_eq!(decoded.status(), 404);
        assert_eq!(decoded.headers()["x-a"], "b");
        assert_eq!(decoded.body(), b"nope");
    }

    #[test]
    fn empty_scheme_is_rejected() {
        for authority in [&b"a.example"[..], b""] {
            let message = bhttp::Message::request(
                b"GET".to_vec(),
                Vec::new(),
                authority.to_vec(),
                b"/x".to_vec(),
            );
            let mut out = Vec::new();
            message
                .write_bhttp(bhttp::Mode::KnownLength, &mut out)
                .expect("write");
            assert!(matches!(decode_request(&out), Err(MessageError::Target)));
        }
    }

    #[test]
    fn invalid_targets_are_rejected() {
        for (authority, path) in [
            (&b"a.example"[..], &b""[..]),
            (b"a.example", b"/x#frag"),
            (b"", b"#f"),
            (b"a.example:abc", b"/"),
            (b"[::1]:8x", b"/"),
            (b"a.example:", b"/"),
            (b"[::1]:", b"/"),
            (b"a.example", b"*"),
            (b"", b"*"),
        ] {
            let message = bhttp::Message::request(
                b"GET".to_vec(),
                b"https".to_vec(),
                authority.to_vec(),
                path.to_vec(),
            );
            let mut out = Vec::new();
            message
                .write_bhttp(bhttp::Mode::KnownLength, &mut out)
                .expect("write");
            assert!(matches!(decode_request(&out), Err(MessageError::Target)));
        }
    }

    #[test]
    fn missing_path_encodes_slash() {
        for (uri, path) in [("https://a.example?y", &b"/?y"[..]), ("x", b"/")] {
            let request = Request::builder()
                .uri(uri)
                .body(Vec::new())
                .expect("valid request");
            let encoded = encode_request(&request).expect("encode");
            let message = bhttp::Message::read_bhttp(&mut Cursor::new(&encoded[..])).expect("read");
            assert_eq!(message.control().path(), Some(path), "{uri}");
        }
    }

    #[test]
    fn conflicting_host_is_rejected() {
        let request = Request::builder()
            .uri("https://a.example/")
            .header("host", "evil.example")
            .body(Vec::new())
            .expect("valid request");
        assert!(matches!(
            encode_request(&request),
            Err(MessageError::Target)
        ));

        let mut message = bhttp::Message::request(
            b"GET".to_vec(),
            b"https".to_vec(),
            b"a.example".to_vec(),
            b"/".to_vec(),
        );
        message.put_header("host", "evil.example");
        let mut out = Vec::new();
        message
            .write_bhttp(bhttp::Mode::KnownLength, &mut out)
            .expect("write");
        assert!(matches!(decode_request(&out), Err(MessageError::Target)));

        // A matching Host (any case) is fine.
        let ok = Request::builder()
            .uri("https://a.example/")
            .header("host", "A.example")
            .body(Vec::new())
            .expect("valid request");
        assert!(decode_request(&encode_request(&ok).expect("encode")).is_ok());
    }
}
