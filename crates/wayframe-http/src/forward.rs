//! A pooled HTTP transport for applications which own routing and admission.
//! Keep one forwarder across requests. Dropping its future cancels an outstanding
//! exchange; dropping the returned body abandons the upstream response stream.
use crate::stream;
use anyhow::{ensure, Result};
use axum::{body::Body, response::Response};
use base64::{engine::general_purpose::STANDARD, Engine};
use futures_util::TryStreamExt;
use http::{header, uri, Extensions, HeaderMap, HeaderValue, Request, Uri, Version};
use http_body::{Body as HttpBody, Frame};
use http_body_util::{BodyExt, BodyStream};
use hyper_util::{
    client::legacy::{connect::HttpConnector, Client},
    rt::{TokioExecutor, TokioIo, TokioTimer},
};
use sha1::{Digest, Sha1};
use std::{
    pin::Pin,
    str::FromStr,
    task::{Context, Poll},
    time::Duration,
};
use tower::{timeout::Timeout, util::BoxCloneSyncService};

type HttpTransport = BoxCloneSyncService<Uri, TokioIo<tokio::net::TcpStream>, tower::BoxError>;

const CONNECT_TIMEOUT: Duration = Duration::from_secs(3);
const POOL_MAX_IDLE_PER_HOST: usize = 32;
// Match the limit enforced when reqwest parses the full destination as an http::Uri.
const MAX_URI_LEN: usize = u16::MAX as usize - 1;

/// Credential trust boundary selected by the application.
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub enum HeaderPolicy {
    /// The gateway authenticates the client and supplies separate service credentials.
    Gateway,
    /// The selected upstream authenticates the client. Pass bearer tokens, cookies and Set-Cookie.
    Proxy,
}

impl HeaderPolicy {
    pub(crate) fn request(self, headers: &mut HeaderMap) {
        stream::strip_hop_headers(headers);
        stream::strip_proxy_identity(headers);
        if self == Self::Gateway {
            headers.remove(http::header::AUTHORIZATION);
            headers.remove(http::header::COOKIE);
        }
        for name in ["traceparent", "tracestate", "baggage"] {
            headers.remove(name);
        }
    }

    pub(crate) fn response(self, headers: &mut HeaderMap) {
        stream::strip_hop_headers(headers);
        headers.remove(http::header::AUTHORIZATION);
        if self == Self::Gateway {
            headers.remove(http::header::SET_COOKIE);
        }
    }
}

fn filter_trailers(
    mut frame: Frame<bytes::Bytes>,
    filter: impl FnOnce(&mut HeaderMap),
) -> Frame<bytes::Bytes> {
    if let Some(trailers) = frame.trailers_mut() {
        filter(trailers);
    }
    frame
}

/// Application-generated forwarding metadata, applied after removing client proxy headers.
#[derive(Clone, Default)]
pub struct UpstreamHeaders(pub HeaderMap);

/// Suppress client-supplied trailers after middleware has established an identity.
#[derive(Clone, Copy)]
pub struct DiscardRequestTrailers;

fn request_trailers(policy: HeaderPolicy, discard: bool, headers: &mut HeaderMap) {
    if discard {
        headers.clear();
    } else {
        policy.request(headers);
    }
}

fn apply_trusted(headers: &mut HeaderMap, extensions: &mut Extensions) {
    if let Some(trusted) = extensions.remove::<UpstreamHeaders>() {
        for name in trusted.0.keys().filter(|k| {
            matches!(
                k.as_str(),
                "host"
                    | "x-forwarded-host"
                    | "x-forwarded-prefix"
                    | "x-forwarded-port"
                    | "x-forwarded-for"
                    | "x-forwarded-proto"
                    | "x-real-ip"
                    | "x-replaced-path"
            )
        }) {
            headers.remove(name);
            for value in trusted.0.get_all(name) {
                headers.append(name.clone(), value.clone());
            }
        }
    }
}

/// Validate the HTTP/1.1 opening handshake and compute its expected server response.
pub fn websocket_accept(req: &Request<Body>) -> Result<HeaderValue> {
    ensure!(
        req.version() == Version::HTTP_11 && req.method() == http::Method::GET,
        "WebSocket requires HTTP/1.1 GET"
    );
    let single = |name: &'static str| {
        let mut values = req.headers().get_all(name).iter();
        values
            .next()
            .filter(|_| values.next().is_none())
            .and_then(|v| v.to_str().ok())
    };
    ensure!(
        single("upgrade").is_some_and(|v| v.eq_ignore_ascii_case("websocket"))
            && req
                .headers()
                .get_all(header::CONNECTION)
                .iter()
                .filter_map(|v| v.to_str().ok())
                .flat_map(|v| v.split(','))
                .any(|v| v.trim().eq_ignore_ascii_case("upgrade"))
            && single("sec-websocket-version") == Some("13"),
        "invalid WebSocket upgrade"
    );
    let key =
        single("sec-websocket-key").ok_or_else(|| anyhow::anyhow!("missing WebSocket key"))?;
    ensure!(STANDARD.decode(key)?.len() == 16, "invalid WebSocket key");
    let mut hash = Sha1::new();
    hash.update(key);
    hash.update(b"258EAFA5-E914-47DA-95CA-C5AB0DC85B11");
    Ok(HeaderValue::from_str(&STANDARD.encode(hash.finalize()))?)
}

/// Fixed HTTP(S) scheme and authority, parsed at registration.
#[derive(Clone, Debug)]
pub struct Origin {
    pub(crate) url: reqwest::Url,
    http: Option<HttpOrigin>,
}

#[derive(Clone, Debug)]
struct HttpOrigin {
    authority: uri::Authority,
    host: HeaderValue,
}

impl Origin {
    fn checked_url(&self, uri: &Uri) -> Result<reqwest::Url> {
        let mut target = self.url.clone();
        target.set_path(uri.path());
        target.set_query(uri.query());
        ensure!(
            target.path() == uri.path() && target.query() == uri.query(),
            "upstream URL would normalize the supplied path or query"
        );
        Ok(target)
    }
}

impl FromStr for Origin {
    type Err = anyhow::Error;

    fn from_str(value: &str) -> Result<Self> {
        let url: reqwest::Url = value.parse()?;
        ensure!(
            matches!(url.scheme(), "http" | "https")
                && url.host_str().is_some()
                && url.username().is_empty()
                && url.password().is_none()
                && url.path() == "/"
                && url.query().is_none()
                && url.fragment().is_none(),
            "upstream must be a fixed HTTP(S) origin with no path, query or credentials"
        );
        let http = url
            .as_str()
            .strip_prefix("http://")
            .and_then(|origin| origin.strip_suffix('/'))
            .and_then(|authority| {
                Some(HttpOrigin {
                    authority: authority.parse().ok()?,
                    host: HeaderValue::from_str(authority).ok()?,
                })
            });
        Ok(Self { url, http })
    }
}

pub(crate) fn client_builder() -> reqwest::ClientBuilder {
    reqwest::Client::builder()
        .no_proxy()
        .redirect(reqwest::redirect::Policy::none())
        .connect_timeout(CONNECT_TIMEOUT)
        .pool_max_idle_per_host(POOL_MAX_IDLE_PER_HOST)
}

/// Clones share the connection pool. Applications set deadlines around admission
/// and this exchange and can use `crate::hold_response` for stream-lifetime guards.
#[derive(Clone)]
pub struct Forwarder {
    http: Client<HttpTransport, Upload>,
    client: reqwest::Client,
    headers: HeaderPolicy,
}

impl Forwarder {
    pub fn new(headers: HeaderPolicy) -> Result<Self> {
        let mut connector = HttpConnector::new();
        connector.set_nodelay(true);
        connector.set_keepalive(Some(Duration::from_secs(15)));
        connector.set_keepalive_interval(Some(Duration::from_secs(15)));
        connector.set_keepalive_retries(Some(3));
        #[cfg(any(target_os = "android", target_os = "fuchsia", target_os = "linux"))]
        connector.set_tcp_user_timeout(Some(Duration::from_secs(30)));
        let http = Client::builder(TokioExecutor::new())
            .pool_timer(TokioTimer::new())
            .pool_idle_timeout(Duration::from_secs(90))
            .pool_max_idle_per_host(POOL_MAX_IDLE_PER_HOST)
            .set_host(false)
            // Recover a stale pooled connection only before Hyper starts writing.
            .retry_canceled_requests(true)
            .build(BoxCloneSyncService::new(Timeout::new(
                connector,
                CONNECT_TIMEOUT,
            )));
        Ok(Self {
            http,
            client: client_builder().retry(reqwest::retry::never()).build()?,
            headers,
        })
    }

    /// Forward one exchange without replay or redirect. Supply an origin-form URI
    /// containing the final encoded path and query after applying application routing.
    pub async fn forward(&self, origin: &Origin, req: Request<Body>) -> Result<Response> {
        self.exchange(
            origin,
            req,
            None::<(hyper::upgrade::OnUpgrade, HeaderValue, ())>,
        )
        .await
    }

    /// Tunnel an HTTP/1.1 WebSocket and retain an admission resource until both streams close.
    pub async fn forward_websocket<G: Send + Unpin + 'static>(
        &self,
        origin: &Origin,
        mut req: Request<Body>,
        resource: G,
    ) -> Result<Response> {
        ensure!(
            self.headers == HeaderPolicy::Proxy,
            "WebSocket requires proxy policy"
        );
        let accept = websocket_accept(&req)?;
        let downstream = hyper::upgrade::on(&mut req);
        self.exchange(origin, req, Some((downstream, accept, resource)))
            .await
    }

    async fn exchange<G: Send + Unpin + 'static>(
        &self,
        origin: &Origin,
        req: Request<Body>,
        upgrade: Option<(hyper::upgrade::OnUpgrade, HeaderValue, G)>,
    ) -> Result<Response> {
        let (mut parts, body) = req.into_parts();
        ensure!(
            parts.method != http::Method::CONNECT
                && (upgrade.is_some() || !parts.headers.contains_key(http::header::UPGRADE)),
            "protocol switching is unsupported"
        );
        ensure!(
            parts.uri.scheme().is_none()
                && parts.uri.authority().is_none()
                && parts.uri.path().starts_with('/'),
            "forwarding requires an origin-form URI"
        );
        let policy = self.headers;
        let discard_trailers = parts
            .extensions
            .remove::<DiscardRequestTrailers>()
            .is_some();
        policy.request(&mut parts.headers);
        if policy == HeaderPolicy::Proxy {
            apply_trusted(&mut parts.headers, &mut parts.extensions);
        }
        if upgrade.is_some() {
            parts
                .headers
                .insert(header::UPGRADE, HeaderValue::from_static("websocket"));
            parts
                .headers
                .insert(header::CONNECTION, HeaderValue::from_static("upgrade"));
        }
        if let Some(origin_http) = &origin.http {
            let path_and_query_len = parts.uri.path_and_query().map_or(0, |pq| pq.as_str().len());
            ensure!(
                "http://".len() + origin_http.authority.as_str().len() + path_and_query_len
                    <= MAX_URI_LEN,
                "upstream URI exceeds the maximum length"
            );
            if !plain_target(&parts.uri) {
                origin.checked_url(&parts.uri)?;
            }
            let mut target = parts.uri.into_parts();
            target.scheme = Some(uri::Scheme::HTTP);
            target.authority = Some(origin_http.authority.clone());
            parts.uri = Uri::from_parts(target)?;
            parts.version = Version::HTTP_11;
            parts.extensions = Extensions::new();
            parts
                .headers
                .entry(header::HOST)
                .or_insert_with(|| origin_http.host.clone());
            // Match reqwest's default even if the header policy removed an incoming Accept.
            parts
                .headers
                .entry(header::ACCEPT)
                .or_insert(HeaderValue::from_static("*/*"));
            let outgoing = Request::from_parts(
                parts,
                Upload {
                    initially_empty: body.is_end_stream(),
                    discard_trailers,
                    body,
                    policy,
                },
            );
            return self.finish_exchange(self.http.request(outgoing).await?, upgrade);
        }

        let target = origin.checked_url(&parts.uri)?;
        let tls_upgrade;
        let client = if upgrade.is_some() {
            tls_upgrade = client_builder()
                .http1_only()
                .retry(reqwest::retry::never())
                .build()?;
            &tls_upgrade
        } else {
            &self.client
        };
        let mut outgoing = client.request(parts.method, target).headers(parts.headers);
        if !body.is_end_stream() {
            let frames = BodyStream::new(body)
                .map_ok(move |frame| {
                    filter_trailers(frame, |h| request_trailers(policy, discard_trailers, h))
                })
                .map_err(|e| stream::StreamError::Source(e.to_string()));
            outgoing = outgoing.body(reqwest::Body::wrap(stream::FrameBody::new(frames)));
        }
        let result: http::Response<reqwest::Body> = outgoing.send().await?.into();
        self.finish_exchange(result, upgrade)
    }

    fn finish_exchange<B, G>(
        &self,
        mut response: http::Response<B>,
        upgrade: Option<(hyper::upgrade::OnUpgrade, HeaderValue, G)>,
    ) -> Result<Response>
    where
        B: HttpBody<Data = bytes::Bytes> + Send + 'static,
        B::Error: Into<axum::BoxError>,
        G: Send + Unpin + 'static,
    {
        if let Some((downstream, accept, resource)) = upgrade {
            if response.status() != http::StatusCode::SWITCHING_PROTOCOLS {
                return Ok(crate::hold_response(
                    self.filter_response(response),
                    resource,
                ));
            }
            ensure!(
                response.headers().get("sec-websocket-accept") == Some(&accept)
                    && response
                        .headers()
                        .get(header::UPGRADE)
                        .is_some_and(|v| v.as_bytes().eq_ignore_ascii_case(b"websocket"))
                    && response
                        .headers()
                        .get_all(header::CONNECTION)
                        .iter()
                        .filter_map(|v| v.to_str().ok())
                        .flat_map(|s| s.split(','))
                        .any(|v| v.trim().eq_ignore_ascii_case("upgrade")),
                "invalid upstream WebSocket handshake"
            );
            let upstream = hyper::upgrade::on(&mut response);
            tokio::spawn(async move {
                let _guard = resource;
                if let Ok((client, server)) = tokio::try_join!(downstream, upstream) {
                    let _ = tokio::io::copy_bidirectional(
                        &mut TokioIo::new(client),
                        &mut TokioIo::new(server),
                    )
                    .await;
                }
            });
            let mut response = self.filter_response(response);
            response
                .headers_mut()
                .insert(header::UPGRADE, HeaderValue::from_static("websocket"));
            response
                .headers_mut()
                .insert(header::CONNECTION, HeaderValue::from_static("upgrade"));
            return Ok(response);
        }
        ensure!(
            response.status() != http::StatusCode::SWITCHING_PROTOCOLS,
            "unsolicited protocol switch"
        );
        Ok(self.filter_response(response))
    }

    fn filter_response<B>(&self, response: http::Response<B>) -> Response
    where
        B: HttpBody<Data = bytes::Bytes> + Send + 'static,
        B::Error: Into<axum::BoxError>,
    {
        let policy = self.headers;
        let (mut parts, body) = response.into_parts();
        policy.response(&mut parts.headers);
        let body = body.map_frame(move |frame| filter_trailers(frame, |h| policy.response(h)));
        Response::from_parts(parts, Body::new(body))
    }
}

struct Upload {
    initially_empty: bool,
    discard_trailers: bool,
    body: Body,
    policy: HeaderPolicy,
}

impl HttpBody for Upload {
    type Data = bytes::Bytes;
    type Error = axum::Error;

    fn poll_frame(
        mut self: Pin<&mut Self>,
        cx: &mut Context<'_>,
    ) -> Poll<Option<Result<Frame<Self::Data>, Self::Error>>> {
        let policy = self.policy;
        let discard_trailers = self.discard_trailers;
        Pin::new(&mut self.body).poll_frame(cx).map(|next| {
            next.map(|result| {
                result.map(|frame| {
                    filter_trailers(frame, |h| request_trailers(policy, discard_trailers, h))
                })
            })
        })
    }

    fn is_end_stream(&self) -> bool {
        // For an upload, Hyper checks Content-Length when poll_frame returns EOF.
        self.initially_empty
    }
}

// Plain targets skip the URL setters. The URL check handles escapes and characters
// that could be rewritten, including literal or percent-encoded dot segments.
fn plain_target(uri: &Uri) -> bool {
    uri.path()
        .bytes()
        .all(|b| b.is_ascii_alphanumeric() || matches!(b, b'/' | b'-' | b'_' | b'~'))
        && uri.query().is_none_or(|query| {
            query
                .bytes()
                .all(|b| b.is_ascii_alphanumeric() || matches!(b, b'-' | b'_' | b'~' | b'=' | b'&'))
        })
}
