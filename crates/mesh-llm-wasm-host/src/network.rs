//! Outbound network capabilities for Wasm guests: `wasi:http` (HTTP client) and
//! the `mesh-llm:plugin/websocket` interface.
//!
//! Both are default-deny. A guest only gets network access when
//!   1. its manifest declares `net:http` / `net:websocket`, and
//!   2. the operator enabled the capability with a non-empty `allowed_hosts`.
//!
//! Every request/connection is validated before any socket is opened:
//!   * scheme: `https`/`wss` always; `http`/`ws` only with `allow_insecure_*`
//!   * host + port must match `allowed_hosts`
//!   * HTTP method must be in `allowed_methods` (if set)
//!   * the host is resolved by us and every resolved IP must be public unless
//!     `allow_private_ips` is set; we then connect to exactly those IPs, so a
//!     DNS answer cannot change between check and connect (no rebinding).
//!
//! Redirects are never followed by the host, so every hop a guest makes is a
//! fresh request that goes through the same validation.

use std::collections::HashMap;
use std::future::Future;
use std::net::{IpAddr, Ipv4Addr, Ipv6Addr, SocketAddr};
use std::pin::Pin;
use std::sync::{Arc, OnceLock};
use std::task::{Context, Poll};
use std::time::Duration;

use bytes::Bytes;
use globset::{Glob, GlobMatcher};
use http::uri::Scheme;
use http_body::{Body, Frame};
use http_body_util::BodyExt;
use tokio::io::{AsyncRead, AsyncWrite};
use tokio::net::TcpStream;
use tokio_tungstenite::WebSocketStream;
use wasmtime_wasi_http::{RequestOptions, WasiBody, WasiHttpHooks};

pub const PERM_HTTP: &str = "net:http";
pub const PERM_WEBSOCKET: &str = "net:websocket";

// ---------------------------------------------------------------------------
// Host allowlist
// ---------------------------------------------------------------------------

#[derive(Clone, Debug, PartialEq, Eq)]
enum PortRule {
    /// No port given: only the scheme's default port (443/80).
    Default,
    Exact(u16),
    Any,
}

#[derive(Clone, Debug)]
struct HostRule {
    pattern: String,
    host: GlobMatcher,
    port: PortRule,
    /// Rule names an exact IP literal or `localhost`: the operator explicitly
    /// chose that address, so the non-public-IP block does not apply to it.
    explicit_address: bool,
}

/// Allowlist of `host[:port]` patterns.
///
/// * `api.example.com`        - that host on the scheme's default port
/// * `*.example.com`          - any subdomain (not `example.com` itself)
/// * `api.example.com:8443`   - explicit port
/// * `api.example.com:*`      - any port
/// * `10.0.0.5`, `[::1]:8080` - IP literals (still subject to `allow_private_ips`)
#[derive(Clone, Debug, Default)]
pub struct HostAllowlist {
    rules: Vec<HostRule>,
}

impl HostAllowlist {
    pub fn parse(entries: &[String]) -> anyhow::Result<Self> {
        let mut rules = Vec::with_capacity(entries.len());
        for raw in entries {
            let entry = raw.trim();
            if entry.is_empty() {
                anyhow::bail!("empty entry in allowed_hosts");
            }
            if entry.contains("://") || entry.contains('/') || entry.contains('@') {
                anyhow::bail!(
                    "allowed_hosts entry '{entry}' must be 'host' or 'host:port', not a URL"
                );
            }
            let (host, port) = split_host_port(entry)
                .ok_or_else(|| anyhow::anyhow!("invalid allowed_hosts entry '{entry}'"))?;
            let host = normalize_host(host);
            if host.is_empty() || host == "*" || host == "**" {
                anyhow::bail!(
                    "allowed_hosts entry '{entry}' would allow every host; list hosts explicitly"
                );
            }
            let port = match port {
                None => PortRule::Default,
                Some("*") => PortRule::Any,
                Some(p) => PortRule::Exact(
                    p.parse()
                        .map_err(|_| anyhow::anyhow!("invalid port in allowed_hosts entry '{entry}'"))?,
                ),
            };
            let explicit_address = host == "localhost" || host.parse::<IpAddr>().is_ok();
            let matcher = Glob::new(&host)
                .map_err(|e| anyhow::anyhow!("invalid allowed_hosts pattern '{entry}': {e}"))?
                .compile_matcher();
            rules.push(HostRule {
                pattern: entry.to_string(),
                host: matcher,
                port,
                explicit_address,
            });
        }
        Ok(Self { rules })
    }

    pub fn is_empty(&self) -> bool {
        self.rules.is_empty()
    }

    pub fn allows(&self, host: &str, port: u16, default_port: u16) -> bool {
        self.matching(host, port, default_port).next().is_some()
    }

    /// True if some matching rule names this exact address (`127.0.0.1`, `localhost`).
    fn explicitly_addressed(&self, host: &str, port: u16, default_port: u16) -> bool {
        self.matching(host, port, default_port)
            .any(|r| r.explicit_address)
    }

    fn matching<'a>(
        &'a self,
        host: &str,
        port: u16,
        default_port: u16,
    ) -> impl Iterator<Item = &'a HostRule> + 'a {
        let host = normalize_host(host);
        self.rules.iter().filter(move |r| {
            r.host.is_match(&host)
                && match r.port {
                    PortRule::Default => port == default_port,
                    PortRule::Exact(p) => port == p,
                    PortRule::Any => true,
                }
        })
    }

    pub fn patterns(&self) -> Vec<&str> {
        self.rules.iter().map(|r| r.pattern.as_str()).collect()
    }
}

/// Splits `host`, `host:port`, `[v6]`, `[v6]:port`. Bare IPv6 without brackets is
/// accepted only without a port.
fn split_host_port(s: &str) -> Option<(&str, Option<&str>)> {
    if let Some(rest) = s.strip_prefix('[') {
        let (host, after) = rest.split_once(']')?;
        return match after {
            "" => Some((host, None)),
            _ => Some((host, Some(after.strip_prefix(':')?))),
        };
    }
    match s.matches(':').count() {
        0 => Some((s, None)),
        1 => {
            let (h, p) = s.split_once(':')?;
            Some((h, Some(p)))
        }
        _ => s.parse::<Ipv6Addr>().ok().map(|_| (s, None)),
    }
}

fn normalize_host(host: &str) -> String {
    host.trim_start_matches('[')
        .trim_end_matches(']')
        .trim_end_matches('.')
        .to_ascii_lowercase()
}

// ---------------------------------------------------------------------------
// Policies
// ---------------------------------------------------------------------------

#[derive(Clone, Debug)]
pub struct HttpPolicy {
    pub allow: bool,
    pub allowed_hosts: HostAllowlist,
    /// Upper-case method names. Empty means any method.
    pub allowed_methods: Vec<String>,
    pub allow_insecure_http: bool,
    pub allow_private_ips: bool,
    pub max_response_bytes: usize,
    pub connect_timeout_ms: u64,
}

impl HttpPolicy {
    pub fn deny() -> Self {
        Self {
            allow: false,
            allowed_hosts: HostAllowlist::default(),
            allowed_methods: Vec::new(),
            allow_insecure_http: false,
            allow_private_ips: false,
            max_response_bytes: 10 * 1024 * 1024,
            connect_timeout_ms: 10_000,
        }
    }

    /// Synchronous checks on an outgoing request (no DNS).
    pub fn check_request(
        &self,
        method: &str,
        scheme: Option<&str>,
        host: Option<&str>,
        port: Option<u16>,
    ) -> Result<Target, String> {
        if !self.allow {
            return Err(format!("{PERM_HTTP} is not granted to this plugin"));
        }
        let tls = match scheme {
            Some("https") => true,
            Some("http") if self.allow_insecure_http => false,
            Some("http") => return Err("plain http is not allowed (use https)".into()),
            Some(other) => return Err(format!("unsupported scheme '{other}'")),
            None => return Err("request has no scheme".into()),
        };
        if !self.allowed_methods.is_empty()
            && !self.allowed_methods.iter().any(|m| m.eq_ignore_ascii_case(method))
        {
            return Err(format!("method {method} is not in allowed_methods"));
        }
        let host = host.filter(|h| !h.is_empty()).ok_or("request has no host")?;
        let default_port = if tls { 443 } else { 80 };
        let port = port.unwrap_or(default_port);
        if !self.allowed_hosts.allows(host, port, default_port) {
            return Err(format!("{host}:{port} is not in allowed_hosts"));
        }
        Ok(Target {
            explicit_address: self.allowed_hosts.explicitly_addressed(host, port, default_port),
            host: normalize_host(host),
            port,
            tls,
        })
    }
}

#[derive(Clone, Debug)]
pub struct WebSocketPolicy {
    pub allow: bool,
    pub allowed_hosts: HostAllowlist,
    pub allow_insecure_ws: bool,
    pub allow_private_ips: bool,
    pub max_connections: usize,
    pub max_frame_bytes: usize,
    pub connect_timeout_ms: u64,
}

impl WebSocketPolicy {
    pub fn deny() -> Self {
        Self {
            allow: false,
            allowed_hosts: HostAllowlist::default(),
            allow_insecure_ws: false,
            allow_private_ips: false,
            max_connections: 0,
            max_frame_bytes: 1_048_576,
            connect_timeout_ms: 10_000,
        }
    }

    /// Validates a guest-supplied URL (no DNS).
    pub fn check_url(&self, url: &str) -> Result<(http::Uri, Target), String> {
        if !self.allow {
            return Err(format!("{PERM_WEBSOCKET} is not granted to this plugin"));
        }
        let uri: http::Uri = url.parse().map_err(|e| format!("invalid url '{url}': {e}"))?;
        let tls = match uri.scheme_str() {
            Some("wss") => true,
            Some("ws") if self.allow_insecure_ws => false,
            Some("ws") => return Err("plain ws:// is not allowed (use wss://)".into()),
            Some(other) => return Err(format!("unsupported scheme '{other}'")),
            None => return Err("url has no scheme".into()),
        };
        if uri.authority().is_some_and(|a| a.as_str().contains('@')) {
            return Err("credentials in websocket url are not allowed".into());
        }
        let host = uri.host().filter(|h| !h.is_empty()).ok_or("url has no host")?;
        let default_port = if tls { 443 } else { 80 };
        let port = uri.port_u16().unwrap_or(default_port);
        if !self.allowed_hosts.allows(host, port, default_port) {
            return Err(format!("{host}:{port} is not in allowed_hosts"));
        }
        let target = Target {
            explicit_address: self.allowed_hosts.explicitly_addressed(host, port, default_port),
            host: normalize_host(host),
            port,
            tls,
        };
        Ok((uri, target))
    }
}

/// A validated destination.
#[derive(Clone, Debug)]
pub struct Target {
    pub host: String,
    pub port: u16,
    pub tls: bool,
    /// The allowlist named this exact IP / `localhost`, so it may be non-public.
    pub explicit_address: bool,
}

// ---------------------------------------------------------------------------
// Resolution, IP filtering, connecting
// ---------------------------------------------------------------------------

/// True for addresses a guest must not reach unless `allow_private_ips` is set:
/// loopback, RFC1918, link-local (incl. cloud metadata), CGNAT, ULA, multicast, etc.
pub fn is_non_public_ip(ip: IpAddr) -> bool {
    match ip {
        IpAddr::V4(v4) => is_non_public_v4(v4),
        IpAddr::V6(v6) => {
            if let Some(v4) = v6.to_ipv4_mapped() {
                return is_non_public_v4(v4);
            }
            let seg0 = v6.segments()[0];
            v6.is_loopback()
                || v6.is_unspecified()
                || v6.is_multicast()
                || (seg0 & 0xfe00) == 0xfc00 // unique local fc00::/7
                || (seg0 & 0xffc0) == 0xfe80 // link-local fe80::/10
                || (seg0 & 0xffc0) == 0xfec0 // site-local (deprecated)
                || seg0 == 0x2001 && v6.segments()[1] == 0x0db8 // documentation
                || seg0 == 0x0064 && v6.segments()[1] == 0xff9b // NAT64 → embeds v4
                || seg0 == 0x2002 // 6to4 → embeds v4
        }
    }
}

fn is_non_public_v4(ip: Ipv4Addr) -> bool {
    let [a, b, c, _] = ip.octets();
    ip.is_loopback()
        || ip.is_private()
        || ip.is_link_local()
        || ip.is_unspecified()
        || ip.is_broadcast()
        || ip.is_multicast()
        || ip.is_documentation()
        || a == 0
        || (a == 100 && (64..=127).contains(&b)) // CGNAT
        || (a == 192 && b == 0 && c == 0) // IETF protocol assignments
        || (a == 198 && (b == 18 || b == 19)) // benchmarking
        || a >= 240 // reserved
}

/// Resolve `target` and reject it if any address is non-public (unless allowed).
/// Rejecting on *any* bad address (rather than filtering) keeps behaviour
/// predictable and stops mixed public/private DNS answers being used as a probe.
pub async fn resolve_checked(
    target: &Target,
    allow_private_ips: bool,
    timeout: Duration,
) -> Result<Vec<SocketAddr>, String> {
    let addrs: Vec<SocketAddr> = if let Ok(ip) = target.host.parse::<IpAddr>() {
        vec![SocketAddr::new(ip, target.port)]
    } else {
        tokio::time::timeout(
            timeout,
            tokio::net::lookup_host((target.host.as_str(), target.port)),
        )
        .await
        .map_err(|_| format!("DNS lookup for {} timed out", target.host))?
        .map_err(|e| format!("DNS lookup for {} failed: {e}", target.host))?
        .collect()
    };
    if addrs.is_empty() {
        return Err(format!("{} did not resolve", target.host));
    }
    if target.explicit_address && target.host == "localhost" {
        // `localhost` was allowlisted to mean loopback, nothing else.
        if let Some(bad) = addrs.iter().find(|a| !a.ip().is_loopback()) {
            return Err(format!("localhost resolves to non-loopback address {}", bad.ip()));
        }
    } else if !allow_private_ips && !target.explicit_address {
        if let Some(bad) = addrs.iter().find(|a| is_non_public_ip(a.ip())) {
            return Err(format!(
                "{} resolves to non-public address {} (set allow_private_ips to permit)",
                target.host,
                bad.ip()
            ));
        }
    }
    Ok(addrs)
}

pub trait IoStream: AsyncRead + AsyncWrite + Send + Unpin + 'static {}
impl<T> IoStream for T where T: AsyncRead + AsyncWrite + Send + Unpin + 'static {}

fn tls_config() -> Arc<rustls::ClientConfig> {
    static CONFIG: OnceLock<Arc<rustls::ClientConfig>> = OnceLock::new();
    CONFIG
        .get_or_init(|| {
            let roots = rustls::RootCertStore {
                roots: webpki_roots::TLS_SERVER_ROOTS.into(),
            };
            let cfg = rustls::ClientConfig::builder_with_provider(Arc::new(
                rustls::crypto::ring::default_provider(),
            ))
            .with_safe_default_protocol_versions()
            .expect("ring provider supports default TLS versions")
            .with_root_certificates(roots)
            .with_no_client_auth();
            Arc::new(cfg)
        })
        .clone()
}

/// Connect to one of the already-validated `addrs`, then wrap in TLS (SNI and
/// certificate validation use the original host name).
pub async fn connect_pinned(
    target: &Target,
    addrs: &[SocketAddr],
    timeout: Duration,
) -> Result<Box<dyn IoStream>, String> {
    let fut = async {
        let mut last_err = None;
        let mut tcp = None;
        for addr in addrs {
            match TcpStream::connect(addr).await {
                Ok(s) => {
                    tcp = Some(s);
                    break;
                }
                Err(e) => last_err = Some(format!("{addr}: {e}")),
            }
        }
        let tcp = tcp.ok_or_else(|| {
            format!(
                "connect to {} failed: {}",
                target.host,
                last_err.unwrap_or_default()
            )
        })?;
        let _ = tcp.set_nodelay(true);
        if !target.tls {
            return Ok(Box::new(tcp) as Box<dyn IoStream>);
        }
        let server_name = match target.host.parse::<IpAddr>() {
            Ok(ip) => rustls::pki_types::ServerName::IpAddress(ip.into()),
            Err(_) => rustls::pki_types::ServerName::try_from(target.host.clone())
                .map_err(|e| format!("invalid TLS server name {}: {e}", target.host))?,
        };
        let tls = tokio_rustls::TlsConnector::from(tls_config())
            .connect(server_name, tcp)
            .await
            .map_err(|e| format!("TLS handshake with {} failed: {e}", target.host))?;
        Ok(Box::new(tls) as Box<dyn IoStream>)
    };
    tokio::time::timeout(timeout, fut)
        .await
        .map_err(|_| format!("connect to {} timed out", target.host))?
}

// ---------------------------------------------------------------------------
// wasi:http hooks
// ---------------------------------------------------------------------------

type HttpError = wasmtime_wasi_http::Error;
type IoFuture = Box<dyn Future<Output = Result<(), HttpError>> + Send>;
type SendFuture =
    Box<dyn Future<Output = Result<(http::Response<WasiBody>, IoFuture), HttpError>> + Send>;

/// `WasiHttpHooks` that enforces [`HttpPolicy`] on every outgoing request.
pub struct PolicyHttpHooks {
    plugin_id: String,
    policy: Arc<HttpPolicy>,
}

impl PolicyHttpHooks {
    pub fn new(plugin_id: impl Into<String>, policy: &HttpPolicy) -> Self {
        Self {
            plugin_id: plugin_id.into(),
            policy: Arc::new(policy.clone()),
        }
    }
}

impl WasiHttpHooks for PolicyHttpHooks {
    fn is_supported_scheme(&mut self, scheme: &Scheme) -> bool {
        // Accept both http and https here so `send_request` enforces
        // `allow` / `allow_insecure_http` and returns `HttpRequestDenied`
        // (with an audit log) instead of wasmtime's generic `HttpProtocolError`.
        *scheme == Scheme::HTTPS || *scheme == Scheme::HTTP
    }

    fn send_request(
        &mut self,
        request: http::Request<WasiBody>,
        options: Option<RequestOptions>,
        _fut: IoFuture,
    ) -> SendFuture {
        let policy = Arc::clone(&self.policy);
        let plugin_id = self.plugin_id.clone();
        Box::new(async move {
            let deny = |reason: String| {
                crate::wh_info!("{plugin_id}: denied outbound HTTP: {reason}");
                HttpError::HttpRequestDenied
            };

            let uri = request.uri();
            let target = policy
                .check_request(
                    request.method().as_str(),
                    uri.scheme_str(),
                    uri.host(),
                    uri.port_u16(),
                )
                .map_err(deny)?;

            // Host is a forbidden guest header, but make sure whatever reaches the
            // wire names the host we validated.
            for value in request.headers().get_all(http::header::HOST) {
                let ok = value
                    .to_str()
                    .ok()
                    .and_then(|v| split_host_port(v).map(|(h, _)| normalize_host(h)))
                    .is_some_and(|h| h == target.host);
                if !ok {
                    return Err(deny(format!("Host header {value:?} does not match {}", target.host)));
                }
            }

            let connect_timeout = Duration::from_millis(policy.connect_timeout_ms);
            let connect_timeout = options
                .as_ref()
                .and_then(|o| o.connect_timeout)
                .map_or(connect_timeout, |t| t.min(connect_timeout));
            let first_byte_timeout = options
                .as_ref()
                .and_then(|o| o.first_byte_timeout)
                .unwrap_or(Duration::from_secs(600));

            let addrs = resolve_checked(&target, policy.allow_private_ips, connect_timeout)
                .await
                .map_err(deny)?;

            crate::wh_debug!(
                "{plugin_id}: HTTP {} {} -> {:?}",
                request.method(),
                request.uri(),
                addrs
            );

            send_pinned(
                request,
                &target,
                &addrs,
                connect_timeout,
                first_byte_timeout,
                policy.max_response_bytes,
            )
            .await
        })
    }
}

async fn send_pinned(
    mut request: http::Request<WasiBody>,
    target: &Target,
    addrs: &[SocketAddr],
    connect_timeout: Duration,
    first_byte_timeout: Duration,
    max_response_bytes: usize,
) -> Result<(http::Response<WasiBody>, IoFuture), HttpError> {
    let stream = connect_pinned(target, addrs, connect_timeout)
        .await
        .map_err(|e| {
            crate::wh_debug!("outbound HTTP connect failed: {e}");
            HttpError::ConnectionRefused
        })?;

    let (mut sender, conn) = tokio::time::timeout(
        connect_timeout,
        hyper::client::conn::http1::handshake(wasmtime_wasi_http::io::TokioIo::new(stream)),
    )
    .await
    .map_err(|_| HttpError::ConnectionTimeout)??;

    // Origin-form request target on the wire.
    *request.uri_mut() = http::Uri::builder()
        .path_and_query(
            request
                .uri()
                .path_and_query()
                .map(|p| p.as_str())
                .unwrap_or("/"),
        )
        .build()
        .map_err(|e| HttpError::InternalError(Some(e.to_string())))?;

    let conn_task = tokio::spawn(conn);

    let response = tokio::time::timeout(first_byte_timeout, sender.send_request(request))
        .await
        .map_err(|_| HttpError::ConnectionReadTimeout)??;

    let response = response.map(|incoming| {
        CappedBody {
            inner: incoming,
            remaining: max_response_bytes,
        }
        .boxed_unsync()
    });

    let io: IoFuture = Box::new(async move {
        match conn_task.await {
            Ok(res) => res.map_err(HttpError::from),
            Err(e) => Err(HttpError::InternalError(Some(e.to_string()))),
        }
    });
    Ok((response, io))
}

/// Response body that errors once more than `remaining` bytes have been received.
struct CappedBody {
    inner: hyper::body::Incoming,
    remaining: usize,
}

impl Body for CappedBody {
    type Data = Bytes;
    type Error = HttpError;

    fn poll_frame(
        mut self: Pin<&mut Self>,
        cx: &mut Context<'_>,
    ) -> Poll<Option<Result<Frame<Bytes>, HttpError>>> {
        match Pin::new(&mut self.inner).poll_frame(cx) {
            Poll::Ready(Some(Ok(frame))) => {
                if let Some(data) = frame.data_ref() {
                    if data.len() > self.remaining {
                        self.remaining = 0;
                        return Poll::Ready(Some(Err(HttpError::HttpResponseBodySize(None))));
                    }
                    self.remaining -= data.len();
                }
                Poll::Ready(Some(Ok(frame)))
            }
            Poll::Ready(Some(Err(e))) => Poll::Ready(Some(Err(HttpError::from(e)))),
            Poll::Ready(None) => Poll::Ready(None),
            Poll::Pending => Poll::Pending,
        }
    }

    fn is_end_stream(&self) -> bool {
        self.inner.is_end_stream()
    }

    fn size_hint(&self) -> http_body::SizeHint {
        self.inner.size_hint()
    }
}

// ---------------------------------------------------------------------------
// WebSocket connection table
// ---------------------------------------------------------------------------

pub type WsStream = WebSocketStream<Box<dyn IoStream>>;

#[derive(Default)]
pub struct WebSocketTable {
    next_id: u32,
    conns: HashMap<u32, WsStream>,
}

impl WebSocketTable {
    pub fn len(&self) -> usize {
        self.conns.len()
    }

    pub fn is_empty(&self) -> bool {
        self.conns.is_empty()
    }

    pub fn insert(&mut self, stream: WsStream) -> u32 {
        loop {
            self.next_id = self.next_id.wrapping_add(1);
            if self.next_id != 0 && !self.conns.contains_key(&self.next_id) {
                break;
            }
        }
        self.conns.insert(self.next_id, stream);
        self.next_id
    }

    pub fn get_mut(&mut self, id: u32) -> Option<&mut WsStream> {
        self.conns.get_mut(&id)
    }

    pub fn remove(&mut self, id: u32) -> Option<WsStream> {
        self.conns.remove(&id)
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn list(entries: &[&str]) -> HostAllowlist {
        HostAllowlist::parse(&entries.iter().map(|s| s.to_string()).collect::<Vec<_>>()).unwrap()
    }

    #[test]
    fn allowlist_matching() {
        let l = list(&["api.example.com", "*.svc.example.com:8443", "ws.example.org:*", "[::1]:9000"]);
        assert!(l.allows("api.example.com", 443, 443));
        assert!(l.allows("API.Example.com.", 443, 443));
        assert!(!l.allows("api.example.com", 8443, 443));
        assert!(!l.allows("evil-api.example.com", 443, 443));
        assert!(l.allows("a.svc.example.com", 8443, 443));
        assert!(!l.allows("svc.example.com", 8443, 443));
        assert!(!l.allows("a.svc.example.com", 443, 443));
        assert!(l.allows("ws.example.org", 1234, 443));
        assert!(l.allows("[::1]", 9000, 443));
    }

    #[test]
    fn allowlist_rejects_wildcard_all_and_urls() {
        for bad in ["*", "*:443", "https://x.com", "x.com/path", "user@x.com", "x.com:notaport"] {
            assert!(HostAllowlist::parse(&[bad.to_string()]).is_err(), "{bad}");
        }
    }

    #[test]
    fn non_public_ips() {
        for ip in [
            "127.0.0.1", "10.1.2.3", "172.16.0.1", "192.168.1.1", "169.254.169.254",
            "100.64.0.1", "0.0.0.0", "::1", "fd00::1", "fe80::1", "::ffff:127.0.0.1",
        ] {
            assert!(is_non_public_ip(ip.parse().unwrap()), "{ip}");
        }
        for ip in ["1.1.1.1", "8.8.8.8", "2606:4700:4700::1111"] {
            assert!(!is_non_public_ip(ip.parse().unwrap()), "{ip}");
        }
    }

    #[test]
    fn http_policy_checks() {
        let mut p = HttpPolicy::deny();
        assert!(p.check_request("GET", Some("https"), Some("api.example.com"), None).is_err());

        p.allow = true;
        p.allowed_hosts = list(&["api.example.com"]);
        p.allowed_methods = vec!["GET".into()];
        assert!(p.check_request("GET", Some("https"), Some("api.example.com"), None).is_ok());
        assert!(p.check_request("POST", Some("https"), Some("api.example.com"), None).is_err());
        assert!(p.check_request("GET", Some("http"), Some("api.example.com"), None).is_err());
        assert!(p.check_request("GET", Some("https"), Some("other.com"), None).is_err());
        assert!(p.check_request("GET", Some("https"), Some("api.example.com"), Some(8080)).is_err());

        p.allow_insecure_http = true;
        assert_eq!(
            p.check_request("GET", Some("http"), Some("api.example.com"), None).unwrap().port,
            80
        );
    }

    #[test]
    fn websocket_policy_checks() {
        let mut p = WebSocketPolicy::deny();
        assert!(p.check_url("wss://stream.example.com/feed").is_err());

        p.allow = true;
        p.allowed_hosts = list(&["stream.example.com"]);
        let (_, t) = p.check_url("wss://stream.example.com/feed?x=1").unwrap();
        assert_eq!((t.host.as_str(), t.port, t.tls), ("stream.example.com", 443, true));
        assert!(p.check_url("ws://stream.example.com/feed").is_err());
        assert!(p.check_url("wss://evil.com/").is_err());
        assert!(p.check_url("wss://user:pw@stream.example.com/").is_err());
        assert!(p.check_url("https://stream.example.com/").is_err());
        assert!(p.check_url("wss://stream.example.com:8443/").is_err());
    }

    #[tokio::test]
    async fn resolve_blocks_private_literal() {
        let mut t = Target {
            host: "127.0.0.1".into(),
            port: 80,
            tls: false,
            explicit_address: false,
        };
        assert!(resolve_checked(&t, false, Duration::from_secs(1)).await.is_err());
        assert!(resolve_checked(&t, true, Duration::from_secs(1)).await.is_ok());
        t.explicit_address = true;
        assert!(resolve_checked(&t, false, Duration::from_secs(1)).await.is_ok());
    }

    #[test]
    fn explicit_loopback_entries() {
        let mut p = HttpPolicy::deny();
        p.allow = true;
        p.allow_insecure_http = true;
        p.allowed_hosts = list(&["127.0.0.1:8888", "localhost:8888", "*.internal.example"]);
        let t = p.check_request("GET", Some("http"), Some("127.0.0.1"), Some(8888)).unwrap();
        assert!(t.explicit_address);
        let t = p.check_request("GET", Some("http"), Some("localhost"), Some(8888)).unwrap();
        assert!(t.explicit_address);
        // wildcard names never bypass the private-IP block
        let t = p.check_request("GET", Some("http"), Some("db.internal.example"), None).unwrap();
        assert!(!t.explicit_address);
    }
}
