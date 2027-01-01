//! Binary HTTP (RFC 9292) encoding and decoding in fixed-size buffers. Encoders
//! zero-pad; decoders do not check padding (RFC 9292 §3.8).

use std::{io::Cursor, net::Ipv6Addr};

use http::{HeaderMap, Request, Response, Uri};

#[derive(Debug, thiserror::Error)]
pub enum MessageError {
    #[error("malformed BHTTP: {0}")]
    Bhttp(#[from] bhttp::Error),
    #[error("invalid HTTP message: {0}")]
    Http(#[from] http::Error),
    #[error("message is longer than the padded length")]
    TooLarge,
    #[error("wrong message kind, CONNECT, or trailers or informational responses present")]
    Unsupported,
    #[error("invalid request target")]
    Target,
    #[error("field value has leading or trailing whitespace")]
    Field,
}

/// Read one padded BHTTP message in either framing mode, ignoring the padding.
pub fn decode<const N: usize>(plaintext: &[u8; N]) -> Result<bhttp::Message, MessageError> {
    Ok(bhttp::Message::read_bhttp(&mut Cursor::new(plaintext))?)
}

/// Convert a decoded BHTTP message into an HTTP request, rejecting other
/// message kinds, trailers, CONNECT, an invalid target or `Host`, and invalid
/// fields.
pub fn parse_request(message: &bhttp::Message) -> Result<Request<Vec<u8>>, MessageError> {
    let control = message.control();
    // CONNECT is checked before its target, which differs from other requests'.
    if !control.is_request()
        || control.method() == Some(&b"CONNECT"[..])
        || !message.trailer().is_empty()
    {
        return Err(MessageError::Unsupported);
    }

    // `http` fills in an empty path and drops a fragment, so check the raw path:
    // a `/` path without a fragment (RFC 9113 §8.3.1). Check the scheme before
    // building the URI too, so an invalid one is a `Target` error either way.
    let scheme = control.scheme().unwrap_or_default();
    let path = control.path().unwrap_or_default();
    let authority = control.authority().unwrap_or_default();
    if !scheme_is_valid(scheme) || !path.starts_with(b"/") || path.contains(&b'#') {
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
    check_field_values(message.header().iter().map(|f| (f.name(), f.value())))?;
    // Invalid methods, field names, and control bytes in values surface here.
    let request = request.body(message.content().to_vec())?;
    // An origin-form `Uri` drops the scheme, so pass it separately.
    check_request(scheme, &request)?;
    Ok(request)
}

/// Encode a response as known-length BHTTP zero-padded to `N` bytes, rejecting
/// 1xx statuses.
pub fn encode_response<const N: usize>(
    response: &Response<Vec<u8>>,
) -> Result<[u8; N], MessageError> {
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

/// Encode a request as known-length BHTTP zero-padded to `N` bytes, defaulting
/// the scheme to `https` and rejecting CONNECT and an invalid target or `Host`.
pub fn encode_request<const N: usize>(request: &Request<Vec<u8>>) -> Result<[u8; N], MessageError> {
    let uri = request.uri();
    let scheme = uri.scheme_str().unwrap_or("https");
    check_request(scheme.as_bytes(), request)?;
    let authority = uri.authority().map_or("", |a| a.as_str());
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
        scheme.into(),
        authority.into(),
        path.into_bytes(),
    );
    write_known_length(message, request.headers(), request.body())
}

/// Convert a decoded BHTTP message into a final HTTP response (client side),
/// rejecting other message kinds, trailers, informational responses, and invalid
/// fields.
pub fn parse_response(message: &bhttp::Message) -> Result<Response<Vec<u8>>, MessageError> {
    let status = message
        .control()
        .status()
        .filter(|status| {
            !status.informational()
                && message.trailer().is_empty()
                && message.informational().is_empty()
        })
        .ok_or(MessageError::Unsupported)?;
    check_field_values(message.header().iter().map(|f| (f.name(), f.value())))?;
    let response = Response::builder().status(status.code());
    let response = message
        .header()
        .iter()
        .fold(response, |b, f| b.header(f.name(), f.value()));
    Ok(response.body(message.content().to_vec())?)
}

/// Whether the scheme matches RFC 3986 §3.1, which `http` does not check: it
/// accepts `1https`, for example.
fn scheme_is_valid(scheme: &[u8]) -> bool {
    scheme.split_first().is_some_and(|(first, rest)| {
        first.is_ascii_alphabetic()
            && rest
                .iter()
                .all(|b| b.is_ascii_alphanumeric() || matches!(b, b'+' | b'-' | b'.'))
    })
}

/// Reject CONNECT, an invalid scheme, a path that is neither empty nor starts
/// with `/` (asterisk-form is not supported), an invalid authority, an `http` or `https` request with neither an authority nor a
/// non-empty `Host` (RFC 9113 §8.3.1), and a repeated, conflicting, or invalid
/// `Host`.
fn check_request(scheme: &[u8], request: &Request<Vec<u8>>) -> Result<(), MessageError> {
    // CONNECT has no target resource here.
    if request.method() == http::Method::CONNECT {
        return Err(MessageError::Unsupported);
    }
    let uri = request.uri();
    let path = uri.path();
    let needs_host = uri.authority().is_none()
        && (scheme.eq_ignore_ascii_case(b"https") || scheme.eq_ignore_ascii_case(b"http"));
    if !scheme_is_valid(scheme)
        || !(path.is_empty() || path.starts_with('/'))
        || !authority_is_valid(uri.authority().map_or("", |a| a.as_str()).as_bytes())
        || (needs_host
            && request
                .headers()
                .get(http::header::HOST)
                .is_none_or(|host| host.is_empty()))
        || host_conflicts(scheme, request)
    {
        return Err(MessageError::Target);
    }
    Ok(())
}

/// Whether `Host` is repeated (RFC 9112 §3.2) or names a different authority
/// than the URI, which takes precedence, after removing an `http` or `https`
/// default port (RFC 9113 §8.3.1, RFC 3986 §6.2.3). Without a URI authority,
/// whether `Host` is not a valid authority.
fn host_conflicts(scheme: &[u8], request: &Request<Vec<u8>>) -> bool {
    let hosts = request.headers().get_all(http::header::HOST);
    if hosts.iter().nth(1).is_some() {
        return true;
    }
    let Some(authority) = request.uri().authority() else {
        return hosts
            .iter()
            .any(|host| !authority_is_valid(host.as_bytes()));
    };
    let default_port: &[u8] = if scheme.eq_ignore_ascii_case(b"https") {
        b":443"
    } else if scheme.eq_ignore_ascii_case(b"http") {
        b":80"
    } else {
        b""
    };
    let authority = authority.as_str().as_bytes();
    let authority = authority.strip_suffix(default_port).unwrap_or(authority);
    hosts.iter().any(|host| {
        let host = host.as_bytes();
        !host
            .strip_suffix(default_port)
            .unwrap_or(host)
            .eq_ignore_ascii_case(authority)
    })
}

/// Whether the authority is empty or a host without userinfo, optionally
/// followed by `:` and one or more digits, where a bracketed host is an IPv6
/// address. An empty port is rejected so each authority has one spelling.
fn authority_is_valid(authority: &[u8]) -> bool {
    if authority.is_empty() {
        return true;
    }
    // `http` rejects invalid characters and unbracketed colons, but not the rest.
    if http::uri::Authority::try_from(authority).is_err() {
        return false;
    }
    let (host, port) = match authority.iter().rposition(|&b| b == b']') {
        Some(i) => authority.split_at(i + 1),
        None => authority
            .iter()
            .rposition(|&b| b == b':')
            .map_or((authority, &[][..]), |i| authority.split_at(i)),
    };
    let host_is_valid = match host.strip_prefix(b"[").and_then(|h| h.strip_suffix(b"]")) {
        Some(ip) => std::str::from_utf8(ip).is_ok_and(|ip| ip.parse::<Ipv6Addr>().is_ok()),
        None => {
            !host.contains(&b'[')
                && !host.contains(&b']')
                && !host.contains(&b'@')
                && (port.is_empty() || !host.is_empty())
        }
    };
    let port_is_valid = match port.split_first() {
        None => true,
        Some((&colon, digits)) => {
            colon == b':' && !digits.is_empty() && digits.iter().all(u8::is_ascii_digit)
        }
    };
    host_is_valid && port_is_valid
}

/// Reject a field value that starts or ends with whitespace, which makes an
/// HTTP/2 message malformed (RFC 9113 §8.2.1) and so BHTTP invalid (RFC 9292 §3.6).
fn check_field_values<'a>(
    mut fields: impl Iterator<Item = (&'a [u8], &'a [u8])>,
) -> Result<(), MessageError> {
    let edge = |b: &u8| matches!(b, b' ' | b'\t');
    // bhttp joins repeated `cookie` lines with `; `, so also reject an empty
    // cookie (RFC 6265 §4.2.1) and whitespace next to that separator, where the
    // lines' edges end up.
    let cookie_edge = |v: &[u8]| {
        v.is_empty()
            || v.windows(2).any(|w| edge(&w[0]) && w[1] == b';')
            || v.windows(3).any(|w| w[..2] == *b"; " && edge(&w[2]))
    };
    if fields.any(|(name, v)| {
        v.first().is_some_and(edge)
            || v.last().is_some_and(edge)
            || (name == b"cookie" && cookie_edge(v))
    }) {
        return Err(MessageError::Field);
    }
    Ok(())
}

fn write_known_length<const N: usize>(
    mut message: bhttp::Message,
    headers: &HeaderMap,
    body: &[u8],
) -> Result<[u8; N], MessageError> {
    check_field_values(
        headers
            .iter()
            .map(|(n, v)| (n.as_str().as_bytes(), v.as_bytes())),
    )?;
    for (name, value) in headers {
        message.put_header(name.as_str(), value.as_bytes());
    }
    message.write_content(body);
    let mut out = [0; N];
    match message.write_bhttp(bhttp::Mode::KnownLength, &mut &mut out[..]) {
        Err(bhttp::Error::Io(e)) if e.kind() == std::io::ErrorKind::WriteZero => {
            Err(MessageError::TooLarge)
        }
        result => result.map(|()| out).map_err(Into::into),
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use http::Method;

    const LEN: usize = 256;

    /// Zero-pad `bytes` to [`LEN`].
    fn padded(bytes: &[u8]) -> [u8; LEN] {
        let mut out = [0; LEN];
        out[..bytes.len()].copy_from_slice(bytes);
        out
    }

    fn decode_request(bytes: &[u8]) -> Result<Request<Vec<u8>>, MessageError> {
        parse_request(&decode(&padded(bytes))?)
    }

    fn decode_response(bytes: &[u8]) -> Result<Response<Vec<u8>>, MessageError> {
        parse_response(&decode(&padded(bytes))?)
    }

    fn sample_request() -> Request<Vec<u8>> {
        Request::builder()
            .method(Method::POST)
            .uri("https://gateway.example/mailbox/abc?x=1")
            .header("content-type", "application/octet-stream")
            .body(b"payload".to_vec())
            .expect("valid request")
    }

    #[test]
    fn encode_zero_pads_and_rejects_overflow() {
        let encoded = encode_response::<LEN>(&Response::new(Vec::new())).expect("fits");
        assert!(encoded.iter().skip(8).all(|&b| b == 0));
        assert!(matches!(
            encode_response::<4>(&Response::new(Vec::new())),
            Err(MessageError::TooLarge)
        ));
    }

    #[test]
    fn request_round_trip_with_padding() {
        let padded = encode_request::<LEN>(&sample_request()).expect("encode");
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
        // http and https need a non-empty Host without an authority; other
        // schemes do not.
        for (scheme, host, ok) in [
            ("https", Some("a.example"), true),
            ("https", None, false),
            ("https", Some(""), false),
            ("http", None, false),
            ("foo", None, true),
        ] {
            let mut message = bhttp::Message::request(
                b"GET".to_vec(),
                scheme.as_bytes().to_vec(),
                Vec::new(),
                b"/k".to_vec(),
            );
            if let Some(host) = host {
                message.put_header("host", host);
            }
            let mut out = Vec::new();
            message
                .write_bhttp(bhttp::Mode::KnownLength, &mut out)
                .expect("write");
            match decode_request(&out) {
                Ok(request) => {
                    assert!(ok, "{scheme} {host:?}");
                    assert_eq!(request.uri(), "/k");
                }
                Err(e) => assert!(
                    !ok && matches!(e, MessageError::Target),
                    "{scheme} {host:?}: {e:?}"
                ),
            }
        }

        // Encoding defaults the scheme to https, so it needs a Host too.
        let request = Request::builder()
            .uri("/k")
            .body(Vec::new())
            .expect("valid request");
        assert!(matches!(
            encode_request::<LEN>(&request),
            Err(MessageError::Target)
        ));
        let request = Request::builder()
            .uri("/k")
            .header("host", "a.example")
            .body(Vec::new())
            .expect("valid request");
        let request =
            decode_request(&encode_request::<LEN>(&request).expect("encode")).expect("decode");
        assert_eq!(request.uri(), "/k");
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
        assert_eq!(decode_request(&out).expect("decode").method(), Method::GET);
    }

    #[test]
    fn nonzero_padding_is_ignored() {
        let mut padded = encode_request::<LEN>(&sample_request()).expect("encode");
        // The sample request is far shorter than LEN, so these bytes are padding.
        padded[LEN - 16..].fill(0xa5);
        assert_eq!(
            parse_request(&decode(&padded).expect("decode"))
                .expect("request")
                .body(),
            b"payload"
        );
    }

    #[test]
    fn userinfo_is_rejected() {
        let request = Request::builder()
            .uri("https://user:pass@a.example/x")
            .body(Vec::new())
            .expect("valid request");
        assert!(matches!(
            encode_request::<LEN>(&request),
            Err(MessageError::Target)
        ));
        let empty_port = Request::builder()
            .uri("https://a.example:/x")
            .body(Vec::new())
            .expect("valid request");
        assert!(matches!(
            encode_request::<LEN>(&empty_port),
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
        assert!(matches!(
            decode_request(&out),
            Err(MessageError::Bhttp(bhttp::Error::InvalidField))
        ));
    }

    #[test]
    fn response_is_not_a_request() {
        let encoded = encode_response::<LEN>(&Response::new(Vec::new())).expect("encode");
        assert!(matches!(
            decode_request(&encoded),
            Err(MessageError::Unsupported)
        ));
    }

    #[test]
    fn connect_is_rejected() {
        // Whatever the target, including the usual empty scheme and path.
        for (scheme, path) in [(&b"https"[..], &b"/"[..]), (b"", b"")] {
            let message = bhttp::Message::request(
                b"CONNECT".to_vec(),
                scheme.to_vec(),
                b"a.example:443".to_vec(),
                path.to_vec(),
            );
            let mut out = Vec::new();
            message
                .write_bhttp(bhttp::Mode::KnownLength, &mut out)
                .expect("write");
            assert!(matches!(
                decode_request(&out),
                Err(MessageError::Unsupported | MessageError::Bhttp(bhttp::Error::InvalidField))
            ));
        }

        let request = Request::builder()
            .method(Method::CONNECT)
            .uri("https://a.example:443/")
            .body(Vec::new())
            .expect("valid request");
        assert!(matches!(
            encode_request::<LEN>(&request),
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
            encode_response::<LEN>(&response),
            Err(MessageError::Unsupported)
        ));

        // A known-length response with an informational 103 before its final 200.
        // Each status is a two-byte varint followed by an empty field section.
        let encoded = [1, 0x40, 103, 0, 0x40, 200, 0];
        assert!(matches!(
            decode_response(&encoded),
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
        let padded = encode_response::<LEN>(&response).expect("encode");
        let decoded = decode_response(&padded).expect("decode");
        assert_eq!(decoded.status(), 404);
        assert_eq!(decoded.headers()["x-a"], "b");
        assert_eq!(decoded.body(), b"nope");
    }

    #[test]
    fn empty_scheme_is_rejected() {
        for (scheme, authority) in [
            (&b""[..], &b"a.example"[..]),
            (b"", b""),
            (b"bad scheme", b""),
            (b"bad scheme", b"a.example"),
            (b"1https", b""),
            (b"+https", b""),
            (b"ht~tps", b""),
        ] {
            if !scheme.is_empty() {
                let uri = format!("{}://a.example/", String::from_utf8_lossy(scheme));
                if let Ok(request) = Request::builder().uri(uri).body(Vec::new()) {
                    assert!(
                        matches!(encode_request::<LEN>(&request), Err(MessageError::Target)),
                        "{scheme:?}"
                    );
                }
            }
            let message = bhttp::Message::request(
                b"GET".to_vec(),
                scheme.to_vec(),
                authority.to_vec(),
                b"/x".to_vec(),
            );
            let mut out = Vec::new();
            message
                .write_bhttp(bhttp::Mode::KnownLength, &mut out)
                .expect("write");
            assert!(
                matches!(
                    decode_request(&out),
                    Err(MessageError::Bhttp(bhttp::Error::InvalidField))
                ),
                "{scheme:?}"
            );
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
            (b"[::1]8080", b"/"),
            (b"[::1]junk:80", b"/"),
            (b"[]", b"/"),
            (b"[a]:443", b"/"),
            (b":80", b"/"),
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
            assert!(matches!(
                decode_request(&out),
                Err(MessageError::Target | MessageError::Bhttp(bhttp::Error::InvalidField))
            ));
        }

        let asterisk = Request::builder()
            .method(Method::OPTIONS)
            .uri("*")
            .body(Vec::new())
            .expect("valid request");
        assert!(matches!(
            encode_request::<LEN>(&asterisk),
            Err(MessageError::Target)
        ));
    }

    #[test]
    fn missing_path_encodes_slash() {
        for (uri, path) in [("https://a.example?y", &b"/?y"[..]), ("x", b"/")] {
            let request = Request::builder()
                .uri(uri)
                .body(Vec::new())
                .expect("valid request");
            let encoded = encode_request::<LEN>(&request).expect("encode");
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
            encode_request::<LEN>(&request),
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
        assert!(decode_request(&encode_request::<LEN>(&ok).expect("encode")).is_ok());

        // The scheme's default port is ignored, but another port conflicts.
        for (uri, host, conflicts) in [
            ("https://a.example:443/", "a.example", false),
            ("https://a.example/", "a.example:443", false),
            ("http://a.example/", "a.example:80", false),
            ("https://a.example/", "a.example:80", true),
            ("ftp://a.example/", "a.example:443", true),
            ("ftp://a.example:21/", "a.example:21", false),
        ] {
            let request = Request::builder()
                .uri(uri)
                .header("host", host)
                .body(Vec::new())
                .expect("valid request");
            let scheme = request.uri().scheme_str().unwrap_or_default();
            assert_eq!(
                host_conflicts(scheme.as_bytes(), &request),
                conflicts,
                "{uri} {host}"
            );
        }

        // The scheme is case-insensitive.
        let mut message = bhttp::Message::request(
            b"GET".to_vec(),
            b"HTTPS".to_vec(),
            b"a.example:443".to_vec(),
            b"/".to_vec(),
        );
        message.put_header("host", "a.example");
        let mut out = Vec::new();
        message
            .write_bhttp(bhttp::Mode::KnownLength, &mut out)
            .expect("write");
        assert!(decode_request(&out).is_ok());

        // A repeated Host is rejected, even if both match.
        let request = Request::builder()
            .uri("https://a.example/")
            .header("host", "a.example")
            .header("host", "a.example")
            .body(Vec::new())
            .expect("valid request");
        assert!(matches!(
            encode_request::<LEN>(&request),
            Err(MessageError::Target)
        ));
        let mut message = bhttp::Message::request(
            b"GET".to_vec(),
            b"https".to_vec(),
            Vec::new(),
            b"/".to_vec(),
        );
        message.put_header("host", "a.example");
        message.put_header("host", "a.example");
        let mut out = Vec::new();
        message
            .write_bhttp(bhttp::Mode::KnownLength, &mut out)
            .expect("write");
        assert!(matches!(decode_request(&out), Err(MessageError::Target)));

        // Without a URI authority, the Host is validated as one.
        for host in [
            "user@a.example",
            "a.example:abc",
            ":80",
            "::1",
            "a/b",
            "a b",
            "a?b",
        ] {
            let request = Request::builder()
                .uri("/")
                .header("host", host)
                .body(Vec::new())
                .expect("valid request");
            assert!(
                matches!(encode_request::<LEN>(&request), Err(MessageError::Target)),
                "{host}"
            );
            let mut message = bhttp::Message::request(
                b"GET".to_vec(),
                b"https".to_vec(),
                Vec::new(),
                b"/".to_vec(),
            );
            message.put_header("host", host);
            let mut out = Vec::new();
            message
                .write_bhttp(bhttp::Mode::KnownLength, &mut out)
                .expect("write");
            assert!(
                matches!(decode_request(&out), Err(MessageError::Target)),
                "{host}"
            );
        }
    }

    #[test]
    fn edge_whitespace_in_field_values_is_rejected() {
        let mut message = bhttp::Message::request(
            b"GET".to_vec(),
            b"https".to_vec(),
            b"a.example".to_vec(),
            b"/".to_vec(),
        );
        message.put_header("x-a", " b");
        let mut out = Vec::new();
        message
            .write_bhttp(bhttp::Mode::KnownLength, &mut out)
            .expect("write");
        assert!(matches!(
            decode_request(&out),
            Err(MessageError::Bhttp(bhttp::Error::InvalidField))
        ));

        // bhttp joins cookie lines with `; `, which must not hide their edges.
        for cookies in [["a=1 ", "b=2"], ["a=1", "\tb=2"], ["", ""]] {
            let mut message = bhttp::Message::request(
                b"GET".to_vec(),
                b"https".to_vec(),
                b"a.example".to_vec(),
                b"/".to_vec(),
            );
            for cookie in cookies {
                message.put_header("cookie", cookie);
            }
            let mut out = Vec::new();
            message
                .write_bhttp(bhttp::Mode::KnownLength, &mut out)
                .expect("write");
            assert!(
                matches!(
                    decode_request(&out),
                    Err(MessageError::Field | MessageError::Bhttp(bhttp::Error::InvalidField))
                ),
                "{cookies:?}"
            );
        }
        let mut message = bhttp::Message::request(
            b"GET".to_vec(),
            b"https".to_vec(),
            b"a.example".to_vec(),
            b"/".to_vec(),
        );
        message.put_header("cookie", "a=1");
        message.put_header("cookie", "b=2");
        let mut out = Vec::new();
        message
            .write_bhttp(bhttp::Mode::KnownLength, &mut out)
            .expect("write");
        let request = decode_request(&out).expect("well-formed cookies");
        assert_eq!(request.headers()["cookie"], "a=1; b=2");

        // So the encoder rejects what the decoder would.
        let request = Request::builder()
            .uri("https://a.example/")
            .header("cookie", "")
            .header("cookie", "")
            .body(Vec::new())
            .expect("valid request");
        assert!(matches!(
            encode_request::<LEN>(&request),
            Err(MessageError::Field)
        ));

        let response = Response::builder()
            .header("x-a", "b\t")
            .body(Vec::new())
            .expect("valid response");
        assert!(matches!(
            encode_response::<LEN>(&response),
            Err(MessageError::Field)
        ));
    }
}
