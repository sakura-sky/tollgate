// SPDX-License-Identifier: MIT
// SPDX-FileCopyrightText: 2026 Andrew Stevens

//! Provider egress: the explicit egress proxy (`providers.egress_proxy`) and
//! the two HTTP clients every provider adapter uses.
//!
//! The proxy carries the provider clients' `https://` requests only. The GCP
//! metadata token request is plain `http://`, so it never goes to the proxy;
//! Postgres and Redis do not use these clients at all.

use std::ffi::OsString;
use std::fmt;
use std::time::Duration;

use crate::config::ProvidersConfig;

/// Connect timeout on both provider clients, with or without a proxy. With a
/// proxy it covers the TCP connect, the proxy's TLS handshake and the
/// `CONNECT` tunnel, so a silent proxy fails as a connect failure (nothing
/// sent, reservation released) instead of waiting out the request timeout.
pub const PROVIDER_CONNECT_TIMEOUT: Duration = Duration::from_secs(10);

/// Destination used only to ask the proxy matcher which proxy it would pick.
const HANDOFF_DESTINATION: &str = "https://tg-handoff.invalid/";

/// Why `TOLLGATE_PROVIDERS__EGRESS_PROXY` was refused. No message carries the
/// value or any part of it, because the value can hold a proxy password.
#[derive(Debug, thiserror::Error)]
pub enum EgressProxyError {
    #[error("TOLLGATE_PROVIDERS__EGRESS_PROXY contains whitespace or a control character")]
    Whitespace,
    #[error(
        "TOLLGATE_PROVIDERS__EGRESS_PROXY must start with exactly http:// or https:// \
         (lower case) followed by the host, and must not contain a backslash"
    )]
    Prefix,
    #[error("TOLLGATE_PROVIDERS__EGRESS_PROXY is not a valid URL")]
    NotAUrl,
    #[error("TOLLGATE_PROVIDERS__EGRESS_PROXY must use the http or https scheme")]
    Scheme,
    #[error(
        "TOLLGATE_PROVIDERS__EGRESS_PROXY carries a user name or password, which is \
         accepted only with an https:// proxy URL, so the credentials are never sent in \
         clear text"
    )]
    CredentialsOverHttp,
    #[error(
        "TOLLGATE_PROVIDERS__EGRESS_PROXY has an @ with no user name or password before it; \
         remove the @, or give the credentials"
    )]
    EmptyUserInfo,
    #[error(
        "TOLLGATE_PROVIDERS__EGRESS_PROXY must name an explicit port other than 0, such as :3128"
    )]
    Port,
    #[error(
        "TOLLGATE_PROVIDERS__EGRESS_PROXY must hold only a scheme, an optional user name \
         and password, a host and a port: no path other than a single trailing /, no query \
         and no fragment"
    )]
    NotOnlyHostAndPort,
    #[error("TOLLGATE_PROVIDERS__EGRESS_PROXY has no host")]
    Host,
    #[error(
        "TOLLGATE_PROVIDERS__EGRESS_PROXY is not read the same way by the HTTP client's \
         proxy matcher, which would connect directly instead"
    )]
    Handoff,
}

/// A parsed `providers.egress_proxy`.
///
/// No derives: `Display` and `Debug` are written by hand and print only
/// `scheme://host:port`, never a user name or password.
pub struct EgressProxy {
    /// The whole value, credentials included. Never formatted or logged.
    url: reqwest::Url,
    port: u16,
    credentials: bool,
}

impl EgressProxy {
    /// Parse the setting. `Ok(None)` for the empty default (direct
    /// connections). Steps run in order and the first failure refuses.
    ///
    /// # Errors
    /// One [`EgressProxyError`] variant per refused rule.
    pub fn parse(value: &str) -> Result<Option<Self>, EgressProxyError> {
        // Step 1: empty means no proxy; whitespace or a control character is
        // refused, not trimmed.
        if value.is_empty() {
            return Ok(None);
        }
        if value.chars().any(|c| c.is_whitespace() || c.is_control()) {
            return Err(EgressProxyError::Whitespace);
        }
        // Step 1b: one written form. The URL parser would otherwise read
        // `https:h:3128`, `https:/h:3128`, `https:\\h:3128`, `https:///h:3128`
        // and `HTTPS://h:3128` as ordinary proxy URLs.
        let Some(rest) = value
            .strip_prefix("https://")
            .or_else(|| value.strip_prefix("http://"))
        else {
            return Err(EgressProxyError::Prefix);
        };
        if rest.starts_with('/') || value.contains('\\') {
            return Err(EgressProxyError::Prefix);
        }
        // Step 2.
        let url = reqwest::Url::parse(value).map_err(|_| EgressProxyError::NotAUrl)?;
        // Step 3.
        let https = match url.scheme() {
            "https" => true,
            "http" => false,
            _ => return Err(EgressProxyError::Scheme),
        };
        // Step 4: credentials only inside TLS to the proxy.
        let credentials = !url.username().is_empty() || url.password().is_some();
        if credentials && !https {
            return Err(EgressProxyError::CredentialsOverHttp);
        }
        // An `@` in the authority with nothing before it: the URL parser drops
        // the empty user information, so the value would silently carry no
        // credentials.
        let authority = rest.split(['/', '?', '#']).next().unwrap_or_default();
        if !credentials && authority.contains('@') {
            return Err(EgressProxyError::EmptyUserInfo);
        }
        // Step 5: an explicit port other than 0. A scheme with no default
        // port reports exactly the port that was written; `url.port()` would
        // drop a scheme-default one (`https://h:443`), which must be accepted.
        let written = reqwest::Url::parse(&format!("tg-port-check://{rest}"))
            .ok()
            .and_then(|u| u.port());
        let port = url.port_or_known_default();
        let port = match (written, port) {
            (Some(w), Some(p)) if w == p && p != 0 => p,
            _ => return Err(EgressProxyError::Port),
        };
        // Step 6: scheme, user information, host and port only.
        if !matches!(url.path(), "" | "/") || url.query().is_some() || url.fragment().is_some() {
            return Err(EgressProxyError::NotOnlyHostAndPort);
        }
        // Step 7.
        let Some(host) = url.host_str().filter(|h| !h.is_empty()) else {
            return Err(EgressProxyError::Host);
        };
        // Step 8: the client must read the value the same way, or it would
        // build without error and connect directly.
        if !handoff_agrees(&url, url.scheme(), host, port, credentials) {
            return Err(EgressProxyError::Handoff);
        }
        Ok(Some(Self {
            url,
            port,
            credentials,
        }))
    }

    /// Whether the value carries a user name or password.
    #[must_use]
    pub fn has_credentials(&self) -> bool {
        self.credentials
    }

    /// The proxy for the provider clients, built from the whole value so
    /// reqwest sends `Proxy-Authorization` to the proxy. `reqwest::Proxy`'s
    /// `Debug`, and any error carrying its URL, print the password: the result
    /// is used once, inline, and an error from it is replaced, never shown.
    fn reqwest_proxy(&self) -> reqwest::Result<reqwest::Proxy> {
        reqwest::Proxy::https(self.url.clone())
    }

    fn write_redacted(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        let host = self.url.host_str().unwrap_or_default();
        write!(f, "{}://{host}:{}", self.url.scheme(), self.port)
    }
}

impl fmt::Display for EgressProxy {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        self.write_redacted(f)
    }
}

impl fmt::Debug for EgressProxy {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        self.write_redacted(f)
    }
}

/// Run hyper-util's proxy matcher, built the way `reqwest::Proxy::https`
/// builds it, on the exact string reqwest hands it, and check that it picks
/// this proxy: same scheme, host and port, credentials exactly when the value
/// has them. hyper-util turns a string it cannot parse into "no proxy".
fn handoff_agrees(
    url: &reqwest::Url,
    scheme: &str,
    host: &str,
    port: u16,
    credentials: bool,
) -> bool {
    let matcher = hyper_util::client::proxy::matcher::Matcher::builder()
        .https(url.as_str())
        .no("")
        .build();
    let Some(intercept) = matcher.intercept(&http::Uri::from_static(HANDOFF_DESTINATION)) else {
        return false;
    };
    let uri = intercept.uri();
    let default_port = match uri.scheme_str() {
        Some("https") => Some(443),
        Some("http") => Some(80),
        _ => None,
    };
    uri.scheme_str() == Some(scheme)
        && uri.host() == Some(host)
        && uri.port_u16().or(default_port) == Some(port)
        && intercept.basic_auth().is_some() == credentials
        && url.as_str().matches('@').count() <= 1
}

/// The buffered and the streaming provider clients, `(http, stream_http)`.
///
/// # Errors
/// If a client cannot be built: with an egress proxy, a fixed message, because
/// the underlying error may carry the proxy URL; without one, the underlying
/// error with context.
pub fn provider_clients(
    providers: &ProvidersConfig,
    egress: Option<&EgressProxy>,
) -> anyhow::Result<(reqwest::Client, reqwest::Client)> {
    build_provider_clients(providers, egress, PROVIDER_CONNECT_TIMEOUT)
}

/// [`provider_clients`] with another connect timeout, for tests that must not
/// wait ten seconds.
#[cfg(test)]
pub(crate) fn provider_clients_with_connect_timeout(
    providers: &ProvidersConfig,
    egress: Option<&EgressProxy>,
    connect_timeout: Duration,
) -> anyhow::Result<(reqwest::Client, reqwest::Client)> {
    build_provider_clients(providers, egress, connect_timeout)
}

fn build_provider_clients(
    providers: &ProvidersConfig,
    egress: Option<&EgressProxy>,
    connect_timeout: Duration,
) -> anyhow::Result<(reqwest::Client, reqwest::Client)> {
    // `.no_proxy()` first: without it reqwest reads HTTP_PROXY, HTTPS_PROXY,
    // ALL_PROXY and NO_PROXY whatever its features. `Proxy::https` matches
    // only `https://` destinations, so the plain `http://` metadata request
    // always connects directly.
    //
    // Do NOT follow redirects: a cross-host redirect would resend the request,
    // including provider credentials (e.g. Anthropic's x-api-key), to another
    // host. Treat any 3xx as an upstream error instead.
    let builder = || -> anyhow::Result<reqwest::ClientBuilder> {
        let mut builder = reqwest::Client::builder().no_proxy();
        if let Some(egress) = egress {
            builder = builder.proxy(egress.reqwest_proxy().map_err(|_| {
                anyhow::anyhow!(
                    "TOLLGATE_PROVIDERS__EGRESS_PROXY could not be given to the HTTP client \
                     (the value is not shown)"
                )
            })?);
        }
        Ok(builder
            .redirect(reqwest::redirect::Policy::none())
            .connect_timeout(connect_timeout))
    };
    let build_failed = |e: reqwest::Error| client_build_error(e, egress.is_some());

    let http = builder()?
        // The PROVIDER timeout, not the local-route one. A non-streaming LLM
        // sends no headers until generation finishes, so this has to allow for a
        // full large response.
        .timeout(providers.request_timeout)
        .build()
        .map_err(build_failed)?;

    // Streaming client for the OpenAI SSE relay: NO total request timeout (a total
    // deadline would sever long streams mid-body), only a connect timeout.
    // Redirects stay disabled (credential protection). Per-read idle timeout and a
    // max stream duration are enforced by the relay task.
    let stream_http = builder()?.build().map_err(build_failed)?;
    Ok((http, stream_http))
}

/// The error for a provider HTTP client that failed to build. With a proxy set
/// the cause is replaced by fixed text, because it may carry
/// `TOLLGATE_PROVIDERS__EGRESS_PROXY`; without one it is kept.
fn client_build_error<E>(err: E, proxy_set: bool) -> anyhow::Error
where
    E: std::error::Error + Send + Sync + 'static,
{
    if proxy_set {
        anyhow::anyhow!(
            "building the provider HTTP clients failed; the cause is not shown because it \
             may carry TOLLGATE_PROVIDERS__EGRESS_PROXY"
        )
    } else {
        anyhow::Error::new(err).context("building the provider HTTP clients failed")
    }
}

/// Proxy variables reqwest would otherwise read, upper and lower case.
const AMBIENT_PROXY_VARIABLES: [&str; 8] = [
    "HTTP_PROXY",
    "http_proxy",
    "HTTPS_PROXY",
    "https_proxy",
    "ALL_PROXY",
    "all_proxy",
    "NO_PROXY",
    "no_proxy",
];

/// The proxy variables set (non-empty) in this process's environment.
#[must_use]
pub fn ambient_proxy_variables() -> Vec<&'static str> {
    ambient_proxy_variables_from(|name| std::env::var_os(name))
}

/// The proxy variables `get` reports as set to a non-empty value.
pub fn ambient_proxy_variables_from(get: impl Fn(&str) -> Option<OsString>) -> Vec<&'static str> {
    AMBIENT_PROXY_VARIABLES
        .into_iter()
        .filter(|name| get(name).is_some_and(|v| !v.is_empty()))
        .collect()
}

/// Log the egress path once at startup: one `info` line, and one `warn` when
/// any proxy variable is set, naming the variables, never their values.
pub fn log_egress(egress: Option<&EgressProxy>, ambient: &[&'static str]) {
    match egress {
        None => tracing::info!(
            egress = "direct",
            proxy_credentials = false,
            "provider traffic connects directly (TOLLGATE_PROVIDERS__EGRESS_PROXY is not set)"
        ),
        Some(proxy) => tracing::info!(
            egress = %proxy,
            proxy_credentials = proxy.has_credentials(),
            "provider traffic uses the egress proxy set in TOLLGATE_PROVIDERS__EGRESS_PROXY"
        ),
    }
    if ambient.is_empty() {
        return;
    }
    let variables = ambient.join(",");
    match egress {
        None => tracing::warn!(
            %variables,
            "proxy environment variables are set and ignored; provider traffic connects \
             directly. Set TOLLGATE_PROVIDERS__EGRESS_PROXY to use an egress proxy"
        ),
        Some(_) => tracing::warn!(
            %variables,
            "proxy environment variables are set and ignored; provider traffic uses the \
             egress proxy set in TOLLGATE_PROVIDERS__EGRESS_PROXY"
        ),
    }
}

/// Stubs and re-exec helpers shared by the egress tests here and in `app` and
/// `providers`.
#[cfg(test)]
pub(crate) mod testing {
    use std::net::SocketAddr;
    use std::path::Path;
    use std::sync::atomic::{AtomicUsize, Ordering};
    use std::sync::{Arc, Mutex};

    use tokio::io::{AsyncRead, AsyncReadExt, AsyncWrite, AsyncWriteExt};
    use tokio::net::TcpListener;
    use tokio_rustls::TlsAcceptor;
    use tokio_rustls::rustls;

    /// The environment variable a re-executed child dispatches on.
    pub(crate) const CHILD_RUN: &str = "TG_EGRESS_CHILD_RUN";
    /// The throwaway CA a child trusts through `SSL_CERT_FILE`.
    pub(crate) const TEST_CA: &str =
        concat!(env!("CARGO_MANIFEST_DIR"), "/testdata/egress-proxy/ca.pem");

    /// Read one HTTP request or response head, and the body its
    /// `Content-Length` announces. `None` if the peer closes first. A first
    /// byte of 0x16 (a TLS handshake record) is returned as read.
    pub(crate) async fn read_message<S: AsyncRead + Unpin>(s: &mut S) -> Option<Vec<u8>> {
        let mut buf = Vec::new();
        let mut chunk = [0u8; 4096];
        loop {
            let n = s.read(&mut chunk).await.ok()?;
            if n == 0 {
                return None;
            }
            buf.extend_from_slice(&chunk[..n]);
            if buf[0] == 0x16 {
                return Some(buf);
            }
            if let Some(end) = buf.windows(4).position(|w| w == b"\r\n\r\n") {
                let head = String::from_utf8_lossy(&buf[..end]).to_ascii_lowercase();
                let len = head
                    .lines()
                    .find_map(|l| l.strip_prefix("content-length:"))
                    .and_then(|v| v.trim().parse::<usize>().ok())
                    .unwrap_or(0);
                while buf.len() < end + 4 + len {
                    let n = s.read(&mut chunk).await.ok()?;
                    if n == 0 {
                        return None;
                    }
                    buf.extend_from_slice(&chunk[..n]);
                }
                return Some(buf);
            }
            if buf.len() > 1 << 20 {
                return None;
            }
        }
    }

    /// An HTTP/1.1 response that closes the connection.
    pub(crate) fn http_reply(status: &str, content_type: &str, body: &str) -> &'static [u8] {
        Box::leak(
            format!(
                "HTTP/1.1 {status}\r\nContent-Type: {content_type}\r\nContent-Length: {}\r\n\
                 Connection: close\r\n\r\n{body}",
                body.len()
            )
            .into_bytes()
            .into_boxed_slice(),
        )
    }

    async fn hold<S: AsyncRead + Unpin>(s: &mut S) {
        let mut sink = [0u8; 1024];
        while matches!(s.read(&mut sink).await, Ok(n) if n > 0) {}
    }

    /// What a destination stub does with each connection.
    #[derive(Clone, Copy)]
    pub(crate) enum StubMode {
        /// Close at once: a TCP accept is all that is counted.
        Close,
        /// Keep the connection open and never write.
        Hold,
        /// Read one request, write this, close.
        Reply(&'static [u8]),
        /// Read one whole request, count it, close without answering.
        ReadAndClose,
    }

    /// A destination on 127.0.0.1 that counts connections and requests.
    pub(crate) struct Stub {
        pub(crate) addr: SocketAddr,
        connections: Arc<AtomicUsize>,
        requests: Arc<AtomicUsize>,
    }

    impl Stub {
        pub(crate) fn connections(&self) -> usize {
            self.connections.load(Ordering::SeqCst)
        }
        pub(crate) fn requests(&self) -> usize {
            self.requests.load(Ordering::SeqCst)
        }
        pub(crate) fn url(&self, scheme: &str) -> String {
            format!("{scheme}://{}", self.addr)
        }
    }

    pub(crate) async fn stub(mode: StubMode) -> Stub {
        let listener = TcpListener::bind("127.0.0.1:0").await.expect("binds");
        let addr = listener.local_addr().expect("addr");
        let connections = Arc::new(AtomicUsize::new(0));
        let requests = Arc::new(AtomicUsize::new(0));
        let (c, r) = (connections.clone(), requests.clone());
        tokio::spawn(async move {
            while let Ok((mut s, _)) = listener.accept().await {
                c.fetch_add(1, Ordering::SeqCst);
                let r = r.clone();
                tokio::spawn(async move {
                    match mode {
                        StubMode::Close => {}
                        StubMode::Hold => hold(&mut s).await,
                        StubMode::Reply(reply) => {
                            if read_message(&mut s).await.is_some() {
                                r.fetch_add(1, Ordering::SeqCst);
                                let _ = s.write_all(reply).await;
                                let _ = s.shutdown().await;
                            }
                        }
                        StubMode::ReadAndClose => {
                            if read_message(&mut s).await.is_some() {
                                r.fetch_add(1, Ordering::SeqCst);
                            }
                        }
                    }
                });
            }
        });
        Stub {
            addr,
            connections,
            requests,
        }
    }

    /// What a stub proxy does with each connection.
    #[derive(Clone, Copy)]
    pub(crate) enum ProxyMode {
        /// Answer every request with 403 (a refused tunnel).
        Refuse,
        /// Accept and never answer.
        Silent,
        /// Complete `CONNECT`, terminate the tunnelled TLS itself with the test
        /// certificate (a TLS-inspecting proxy), read the request, then write
        /// this answer, or with `None` close without answering.
        Inspect(Option<&'static [u8]>),
        /// Complete `CONNECT`, then close the tunnel at this point.
        CloseTunnel(TunnelClose),
    }

    /// Where a [`ProxyMode::CloseTunnel`] proxy closes the tunnel.
    #[derive(Clone, Copy, Debug)]
    pub(crate) enum TunnelClose {
        /// Straight after the `200` answer to `CONNECT`.
        AtOnce,
        /// After reading the client's TLS ClientHello, before answering it.
        AfterClientHello,
        /// After the TLS session (the test certificate, as an inspecting
        /// proxy) is established, without reading the request.
        AfterHandshake,
    }

    /// A proxy on 127.0.0.1, plain or TLS, recording every head it reads.
    pub(crate) struct ProxyStub {
        pub(crate) addr: SocketAddr,
        connections: Arc<AtomicUsize>,
        heads: Arc<Mutex<Vec<Vec<u8>>>>,
        answered: Arc<AtomicUsize>,
        inspected: Arc<AtomicUsize>,
        closed: Arc<AtomicUsize>,
    }

    impl ProxyStub {
        pub(crate) fn connections(&self) -> usize {
            self.connections.load(Ordering::SeqCst)
        }
        /// Every head read from a client, first bytes included.
        pub(crate) fn heads(&self) -> Vec<Vec<u8>> {
            self.heads.lock().unwrap().clone()
        }
        /// The heads that are `CONNECT` requests, as text.
        pub(crate) fn connects(&self) -> Vec<String> {
            self.heads()
                .iter()
                .filter(|h| h.starts_with(b"CONNECT "))
                .map(|h| String::from_utf8_lossy(h).into_owned())
                .collect()
        }
        /// Requests read inside an inspected tunnel.
        pub(crate) fn inspected(&self) -> usize {
            self.inspected.load(Ordering::SeqCst)
        }
        /// Answers written inside an inspected tunnel.
        pub(crate) fn answered(&self) -> usize {
            self.answered.load(Ordering::SeqCst)
        }
        /// Tunnels a [`ProxyMode::CloseTunnel`] proxy closed at its point.
        pub(crate) fn closed(&self) -> usize {
            self.closed.load(Ordering::SeqCst)
        }
        /// The proxy URL, `scheme://[userinfo@]127.0.0.1:port`.
        pub(crate) fn url(&self, scheme: &str, userinfo: &str) -> String {
            format!("{scheme}://{userinfo}{}", self.addr)
        }
    }

    pub(crate) fn tls_acceptor() -> TlsAcceptor {
        use rustls::pki_types::pem::PemObject;
        use rustls::pki_types::{CertificateDer, PrivateKeyDer};
        let certs = CertificateDer::pem_slice_iter(include_bytes!(
            "../testdata/egress-proxy/localhost.pem"
        ))
        .collect::<Result<Vec<_>, _>>()
        .expect("certificate");
        let key = PrivateKeyDer::from_pem_slice(include_bytes!(
            "../testdata/egress-proxy/localhost-key.pem"
        ))
        .expect("key");
        let config = rustls::ServerConfig::builder_with_provider(Arc::new(
            rustls::crypto::aws_lc_rs::default_provider(),
        ))
        .with_safe_default_protocol_versions()
        .expect("protocol versions")
        .with_no_client_auth()
        .with_single_cert(certs, key)
        .expect("server config");
        TlsAcceptor::from(Arc::new(config))
    }

    async fn serve_proxy<S: AsyncRead + AsyncWrite + Unpin>(
        mut s: S,
        mode: ProxyMode,
        heads: Arc<Mutex<Vec<Vec<u8>>>>,
        inspected: Arc<AtomicUsize>,
        answered: Arc<AtomicUsize>,
        closed: Arc<AtomicUsize>,
    ) {
        if let ProxyMode::Silent = mode {
            return hold(&mut s).await;
        }
        let Some(head) = read_message(&mut s).await else {
            return;
        };
        let connect = head.starts_with(b"CONNECT ");
        heads.lock().unwrap().push(head);
        match mode {
            ProxyMode::Inspect(reply) if connect => {
                if s.write_all(b"HTTP/1.1 200 Connection established\r\n\r\n")
                    .await
                    .is_err()
                {
                    return;
                }
                let Ok(mut inner) = tls_acceptor().accept(s).await else {
                    return;
                };
                if read_message(&mut inner).await.is_none() {
                    return;
                }
                inspected.fetch_add(1, Ordering::SeqCst);
                if let Some(reply) = reply {
                    if inner.write_all(reply).await.is_ok() {
                        answered.fetch_add(1, Ordering::SeqCst);
                    }
                    let _ = inner.shutdown().await;
                }
            }
            ProxyMode::CloseTunnel(point) if connect => {
                if s.write_all(b"HTTP/1.1 200 Connection established\r\n\r\n")
                    .await
                    .is_err()
                {
                    return;
                }
                match point {
                    TunnelClose::AtOnce => {}
                    TunnelClose::AfterClientHello => {
                        let Some(hello) = read_message(&mut s).await else {
                            return;
                        };
                        if hello[0] != 0x16 {
                            return;
                        }
                    }
                    TunnelClose::AfterHandshake => {
                        let Ok(inner) = tls_acceptor().accept(s).await else {
                            return;
                        };
                        closed.fetch_add(1, Ordering::SeqCst);
                        drop(inner);
                        return;
                    }
                }
                closed.fetch_add(1, Ordering::SeqCst);
            }
            _ => {
                let _ = s
                    .write_all(
                        b"HTTP/1.1 403 Forbidden\r\nContent-Length: 0\r\nConnection: close\r\n\r\n",
                    )
                    .await;
                let _ = s.shutdown().await;
            }
        }
    }

    /// A stub proxy; with `tls`, the client's connection to it is TLS with
    /// the test certificate.
    pub(crate) async fn proxy(mode: ProxyMode, tls: bool) -> ProxyStub {
        proxy_on("127.0.0.1:0", mode, tls).await
    }

    /// [`proxy`] on a given address. Fails the test, naming the address, if
    /// it cannot be bound.
    pub(crate) async fn proxy_on(bind: &str, mode: ProxyMode, tls: bool) -> ProxyStub {
        let listener = TcpListener::bind(bind)
            .await
            .unwrap_or_else(|e| panic!("cannot bind the stub proxy on {bind}: {e}"));
        let addr = listener.local_addr().expect("addr");
        let connections = Arc::new(AtomicUsize::new(0));
        let heads = Arc::new(Mutex::new(Vec::new()));
        let answered = Arc::new(AtomicUsize::new(0));
        let inspected = Arc::new(AtomicUsize::new(0));
        let closed = Arc::new(AtomicUsize::new(0));
        let (c, h, a, i, x) = (
            connections.clone(),
            heads.clone(),
            answered.clone(),
            inspected.clone(),
            closed.clone(),
        );
        tokio::spawn(async move {
            while let Ok((s, _)) = listener.accept().await {
                c.fetch_add(1, Ordering::SeqCst);
                let (h, a, i, x) = (h.clone(), a.clone(), i.clone(), x.clone());
                tokio::spawn(async move {
                    if tls {
                        if let Ok(s) = tls_acceptor().accept(s).await {
                            serve_proxy(s, mode, h, i, a, x).await;
                        }
                    } else {
                        serve_proxy(s, mode, h, i, a, x).await;
                    }
                });
            }
        });
        ProxyStub {
            addr,
            connections,
            heads,
            answered,
            inspected,
            closed,
        }
    }

    /// The `Proxy-Authorization` value in a head, if any.
    pub(crate) fn proxy_authorization(head: &str) -> Option<String> {
        head.lines().find_map(|l| {
            let (name, value) = l.split_once(':')?;
            name.eq_ignore_ascii_case("proxy-authorization")
                .then(|| value.trim().to_owned())
        })
    }

    /// `Basic ` and the standard base64 of `user:password`.
    pub(crate) fn basic(user_password: &str) -> String {
        const T: &[u8; 64] = b"ABCDEFGHIJKLMNOPQRSTUVWXYZabcdefghijklmnopqrstuvwxyz0123456789+/";
        let mut out = String::from("Basic ");
        for c in user_password.as_bytes().chunks(3) {
            let n = c
                .iter()
                .enumerate()
                .fold(0u32, |n, (i, b)| n | u32::from(*b) << (16 - 8 * i));
            for i in 0..4 {
                if i <= c.len() {
                    out.push(char::from(T[(n >> (18 - 6 * i) & 63) as usize]));
                } else {
                    out.push('=');
                }
            }
        }
        out
    }

    /// Re-execute this test binary to run one ignored child test with `run`
    /// as its run id and `envs` set on the child only. Every proxy variable,
    /// `REQUEST_METHOD` and every `TOLLGATE_*` variable of the parent is
    /// removed first. Checks the child passed, ran exactly one test, and
    /// printed its done line; returns what follows `run=<id>` on that line.
    pub(crate) fn run_child(
        test: &str,
        run: &str,
        envs: &[(&str, String)],
        dir: Option<&Path>,
    ) -> String {
        let mut cmd = std::process::Command::new(std::env::current_exe().expect("test binary"));
        cmd.args([
            test,
            "--exact",
            "--ignored",
            "--nocapture",
            "--test-threads=1",
        ]);
        for name in super::AMBIENT_PROXY_VARIABLES
            .into_iter()
            .chain(["REQUEST_METHOD"])
        {
            cmd.env_remove(name);
        }
        for (name, _) in std::env::vars_os() {
            if name.to_string_lossy().starts_with("TOLLGATE_") {
                cmd.env_remove(name);
            }
        }
        cmd.env(CHILD_RUN, run);
        for (name, value) in envs {
            cmd.env(name, value);
        }
        if let Some(dir) = dir {
            cmd.current_dir(dir);
        }
        let out = cmd.output().expect("the child runs");
        let stdout = String::from_utf8_lossy(&out.stdout);
        let stderr = String::from_utf8_lossy(&out.stderr);
        assert!(
            out.status.success(),
            "child {run} failed\n{stdout}\n{stderr}"
        );
        assert!(
            stdout.contains(" 1 passed;") && stdout.contains(" 0 failed;"),
            "child {run} did not run exactly one test\n{stdout}"
        );
        let marker = format!("egress-child-done run={run}");
        let rest = stdout
            .lines()
            .find_map(|l| l.split_once(&marker).map(|(_, rest)| rest))
            .unwrap_or_else(|| panic!("child {run} returned early\n{stdout}"));
        rest.trim().to_owned()
    }

    /// The child's done line, printed after all its own assertions.
    pub(crate) fn child_done(run: &str, counts: &str) {
        println!("egress-child-done run={run} {counts}");
    }

    /// A fresh empty directory under the system temporary directory.
    pub(crate) fn empty_dir(tag: &str) -> std::path::PathBuf {
        let dir = std::env::temp_dir().join(format!(
            "tollgate-egress-{tag}-{}-{}",
            std::process::id(),
            uuid::Uuid::new_v4()
        ));
        std::fs::create_dir(&dir).expect("temporary directory");
        dir
    }
}

#[cfg(test)]
mod tests {
    use super::testing::{
        CHILD_RUN, ProxyMode, StubMode, TEST_CA, basic, child_done, http_reply, proxy,
        proxy_authorization, run_child, stub,
    };
    use super::*;
    use crate::config::Config;
    use crate::providers::TokenSource;

    const CHILD: &str = "egress::tests::ambient_env_child";

    fn providers() -> ProvidersConfig {
        Config::default().providers
    }

    fn parse(value: &str) -> EgressProxy {
        EgressProxy::parse(value)
            .unwrap_or_else(|e| panic!("refused: {e}"))
            .expect("a proxy")
    }

    fn token_reply() -> &'static [u8] {
        http_reply(
            "200 OK",
            "application/json",
            r#"{"access_token":"tok","expires_in":3600}"#,
        )
    }

    fn child_env(name: &str) -> String {
        std::env::var(name).unwrap_or_default()
    }

    /// Run in a re-executed child only, dispatched on its run id; without
    /// one it does nothing. Runs that need the environment (proxy variables,
    /// `SSL_CERT_FILE`, `TOLLGATE_*`) live here, because the environment is
    /// process-wide.
    #[test]
    #[ignore = "re-executed by the egress tests with a run id"]
    fn ambient_env_child() {
        let Ok(run) = std::env::var(CHILD_RUN) else {
            return;
        };
        let rt = tokio::runtime::Builder::new_current_thread()
            .enable_all()
            .build()
            .expect("runtime");
        match run.as_str() {
            "ambient" => rt.block_on(ambient_child()),
            "config-env" | "config-default" => {
                let cfg = Config::load(None).expect("config loads");
                let want = child_env("TG_EGRESS_CHILD_WANT");
                assert_eq!(cfg.providers.egress_proxy, want, "{run}");
                child_done(&run, &format!("equal=true empty={}", want.is_empty()));
            }
            "credentials" => rt.block_on(credentials_child()),
            "https-forms" => rt.block_on(https_forms_child()),
            "read-then-close" => rt.block_on(read_then_close_child()),
            "redirect" => rt.block_on(redirect_child()),
            "trusted-proxy" => rt.block_on(trusted_proxy_child()),
            "port-443" => rt.block_on(port_443_child()),
            other => panic!("unknown run {other}"),
        }
    }

    /// One run of `ambient_proxy_variables_do_not_reach_provider_clients`: a request with each provider client, one metadata fetch,
    /// and two control requests from a client that reads the environment.
    async fn ambient_child() {
        let setting = child_env("TG_EGRESS_CHILD_SETTING");
        let egress = EgressProxy::parse(&setting).expect("setting parses");
        let (http, stream_http) =
            provider_clients(&providers(), egress.as_ref()).expect("clients build");
        assert!(
            http.get(child_env("TG_EGRESS_CHILD_DEST_A"))
                .send()
                .await
                .is_err()
        );
        assert!(
            stream_http
                .get(child_env("TG_EGRESS_CHILD_DEST_B"))
                .send()
                .await
                .is_err()
        );
        let token = TokenSource::new(String::new())
            .with_metadata_url(child_env("TG_EGRESS_CHILD_METADATA"))
            .token(&http)
            .await
            .expect("metadata answers directly");
        assert_eq!(token, "tok");
        // Control: a client that does not call `.no_proxy()` reads the
        // environment.
        let ambient = reqwest::Client::builder().build().expect("client builds");
        let _ = ambient
            .get(child_env("TG_EGRESS_CHILD_CONTROL_HTTPS"))
            .send()
            .await;
        let _ = ambient
            .get(child_env("TG_EGRESS_CHILD_CONTROL_HTTP"))
            .send()
            .await;
        child_done("ambient", "provider=2 metadata=1 control=2");
    }

    /// Ambient proxy variables never reach the provider clients or the
    /// metadata request; the configured proxy does, whatever `NO_PROXY` says.
    /// Each run is its own child process. Control: in the same child a client
    /// that reads the environment is sent to the ambient proxy (runs 1, 2 and
    /// 3b) or straight past it by `NO_PROXY=*` (run 3), so the variables were
    /// live; every destination stub counts a direct hit, so "nothing reached"
    /// cannot pass.
    #[tokio::test(flavor = "multi_thread")]
    async fn ambient_proxy_variables_do_not_reach_provider_clients() {
        for run in ["1", "2", "3", "3b"] {
            let dest_a = stub(StubMode::Close).await;
            let dest_b = stub(StubMode::Close).await;
            let metadata = stub(StubMode::Reply(token_reply())).await;
            let control_https = stub(StubMode::Close).await;
            let control_http =
                stub(StubMode::Reply(http_reply("200 OK", "text/plain", "ok"))).await;
            let ambient = proxy(ProxyMode::Refuse, false).await;
            let configured = proxy(ProxyMode::Refuse, false).await;
            let ambient_url = ambient.url("http", "");
            // Destinations by name: `NO_PROXY=*` matches host names only, never
            // an IP address (hyper-util `matcher.rs` `NoProxy::contains`), so with
            // 127.0.0.1 run 3 would prove nothing.
            let local = |scheme: &str, port: u16| format!("{scheme}://localhost:{port}");
            let mut envs = vec![
                ("TG_EGRESS_CHILD_DEST_A", local("https", dest_a.addr.port())),
                ("TG_EGRESS_CHILD_DEST_B", local("https", dest_b.addr.port())),
                (
                    "TG_EGRESS_CHILD_METADATA",
                    format!("{}/token", local("http", metadata.addr.port())),
                ),
                (
                    "TG_EGRESS_CHILD_CONTROL_HTTPS",
                    local("https", control_https.addr.port()),
                ),
                (
                    "TG_EGRESS_CHILD_CONTROL_HTTP",
                    format!("{}/", local("http", control_http.addr.port())),
                ),
            ];
            let upper = [
                ("HTTP_PROXY", ambient_url.clone()),
                ("HTTPS_PROXY", ambient_url.clone()),
                ("ALL_PROXY", ambient_url.clone()),
            ];
            match run {
                "1" => {
                    envs.extend(upper);
                    envs.push(("NO_PROXY", "unused.invalid".to_owned()));
                }
                "2" => {
                    envs.extend(upper);
                    envs.push(("TG_EGRESS_CHILD_SETTING", configured.url("http", "")));
                }
                "3" => {
                    envs.extend(upper);
                    envs.push(("NO_PROXY", "*".to_owned()));
                    envs.push(("no_proxy", "*".to_owned()));
                    envs.push(("TG_EGRESS_CHILD_SETTING", configured.url("http", "")));
                }
                _ => {
                    envs.push(("http_proxy", ambient_url.clone()));
                    envs.push(("https_proxy", ambient_url.clone()));
                    envs.push(("all_proxy", ambient_url.clone()));
                    envs.push(("no_proxy", "unused.invalid".to_owned()));
                }
            }
            let counts =
                tokio::task::spawn_blocking(move || run_child(CHILD, "ambient", &envs, None))
                    .await
                    .expect("child joins");
            assert_eq!(counts, "provider=2 metadata=1 control=2", "run {run}");

            let proxied = run == "2" || run == "3";
            let want_direct = usize::from(!proxied);
            assert_eq!(dest_a.connections(), want_direct, "run {run}: http client");
            assert_eq!(
                dest_b.connections(),
                want_direct,
                "run {run}: stream client"
            );
            assert_eq!(metadata.connections(), 1, "run {run}: metadata direct");
            assert_eq!(metadata.requests(), 1, "run {run}: metadata direct");
            if proxied {
                let connects = configured.connects();
                assert_eq!(connects.len(), 2, "run {run}: {connects:?}");
                let a = format!("CONNECT localhost:{} ", dest_a.addr.port());
                let b = format!("CONNECT localhost:{} ", dest_b.addr.port());
                assert!(connects[0].starts_with(&a), "run {run}: {connects:?}");
                assert!(connects[1].starts_with(&b), "run {run}: {connects:?}");
            } else {
                assert_eq!(configured.connections(), 0, "run {run}");
            }
            // The ambient proxy saw the control requests only.
            let heads: Vec<String> = ambient
                .heads()
                .iter()
                .map(|h| String::from_utf8_lossy(h).into_owned())
                .collect();
            if run == "3" {
                assert!(heads.is_empty(), "run 3: {heads:?}");
                assert_eq!(control_https.connections(), 1, "run 3: NO_PROXY live");
                assert_eq!(control_http.requests(), 1, "run 3: NO_PROXY live");
            } else {
                assert_eq!(heads.len(), 2, "run {run}: {heads:?}");
                let https = format!("CONNECT localhost:{} ", control_https.addr.port());
                let http = format!("GET http://localhost:{}/ ", control_http.addr.port());
                assert!(heads[0].starts_with(&https), "run {run}: {heads:?}");
                assert!(heads[1].starts_with(&http), "run {run}: {heads:?}");
                assert_eq!(control_https.connections(), 0, "run {run}");
                assert_eq!(control_http.connections(), 0, "run {run}");
            }
        }
    }

    /// Both provider clients send `CONNECT host:port` to the configured proxy.
    /// Control: the count is exactly one per client, and the destination is
    /// never reached directly.
    #[tokio::test]
    async fn configured_proxy_gets_connect_from_both_provider_clients() {
        let dest = stub(StubMode::Close).await;
        let px = proxy(ProxyMode::Refuse, false).await;
        let egress = parse(&px.url("http", ""));
        let (http, stream_http) = provider_clients(&providers(), Some(&egress)).expect("clients");
        assert!(http.get(dest.url("https")).send().await.is_err());
        assert_eq!(px.connects().len(), 1, "{:?}", px.connects());
        assert!(stream_http.get(dest.url("https")).send().await.is_err());
        let connects = px.connects();
        assert_eq!(connects.len(), 2, "{connects:?}");
        for c in &connects {
            assert!(
                c.starts_with(&format!("CONNECT {} HTTP/1.1\r\n", dest.addr)),
                "{c}"
            );
        }
        assert_eq!(dest.connections(), 0);
    }

    /// Every accepted plain `http://` form is used: exactly one `CONNECT`
    /// each, and no direct connection. The `https://` forms, credentials
    /// included, run in a child that trusts the test CA. The IPv6 and
    /// default-port forms are in `proxy_forms_on_ipv6_and_default_ports_are_used`.
    #[tokio::test(flavor = "multi_thread")]
    async fn every_accepted_proxy_form_is_used() {
        for form in [
            "http://127.0.0.1:{port}",
            "http://127.0.0.1:{port}/",
            "http://localhost:{port}",
            "http://LOCALHOST:{port}",
        ] {
            let dest = stub(StubMode::Close).await;
            let px = proxy(ProxyMode::Refuse, false).await;
            let value = form.replace("{port}", &px.addr.port().to_string());
            let egress = parse(&value);
            let (http, _) = provider_clients(&providers(), Some(&egress)).expect("clients");
            assert!(http.get(dest.url("https")).send().await.is_err());
            assert_eq!(px.connects().len(), 1, "{form}");
            assert_eq!(dest.connections(), 0, "{form}");
        }
        let counts = tokio::task::spawn_blocking(|| {
            run_child(
                CHILD,
                "https-forms",
                &[("SSL_CERT_FILE", TEST_CA.to_owned())],
                None,
            )
        })
        .await
        .expect("child joins");
        assert_eq!(counts, "forms=6 connects=6 direct=0");
    }

    /// The accepted forms that need the IPv6 loopback or a privileged port:
    /// `http://[::1]:<port>`, `http://127.0.0.1:80`, and
    /// `https://127.0.0.1:443` in a child that trusts the test CA. Each gets
    /// exactly one `CONNECT` and no direct connection. Ignored by default,
    /// because the IPv6 loopback may be off and ports 80 and 443 may need
    /// privileges or be in use; run it with `--ignored`. It fails, naming the
    /// address, if a form cannot be bound; it never skips one.
    #[tokio::test(flavor = "multi_thread")]
    #[ignore = "needs the IPv6 loopback and ports 80 and 443; run with --ignored"]
    async fn proxy_forms_on_ipv6_and_default_ports_are_used() {
        use super::testing::proxy_on;
        for (bind, form) in [
            ("[::1]:0", "http://[::1]:{port}"),
            ("127.0.0.1:80", "http://127.0.0.1:{port}"),
        ] {
            let dest = stub(StubMode::Close).await;
            let px = proxy_on(bind, ProxyMode::Refuse, false).await;
            let value = form.replace("{port}", &px.addr.port().to_string());
            let egress = parse(&value);
            let (http, _) = provider_clients(&providers(), Some(&egress)).expect("clients");
            assert!(http.get(dest.url("https")).send().await.is_err());
            assert_eq!(px.connects().len(), 1, "{value}");
            assert_eq!(dest.connections(), 0, "{value}");
        }
        let counts = tokio::task::spawn_blocking(|| {
            run_child(
                CHILD,
                "port-443",
                &[("SSL_CERT_FILE", TEST_CA.to_owned())],
                None,
            )
        })
        .await
        .expect("child joins");
        assert_eq!(counts, "connects=1 direct=0");
    }

    async fn port_443_child() {
        use super::testing::proxy_on;
        let dest = stub(StubMode::Close).await;
        let px = proxy_on("127.0.0.1:443", ProxyMode::Refuse, true).await;
        let egress = parse("https://127.0.0.1:443");
        let (http, _) = provider_clients(&providers(), Some(&egress)).expect("clients");
        assert!(http.get(dest.url("https")).send().await.is_err());
        let connects = px.connects().len();
        assert_eq!(connects, 1);
        assert_eq!(dest.connections(), 0);
        child_done(
            "port-443",
            &format!("connects={connects} direct={}", dest.connections()),
        );
    }

    async fn https_forms_child() {
        let forms = [
            ("", None),
            ("tg-user:SECRETMARK@", Some("tg-user:SECRETMARK")),
            ("tg-user@", Some("tg-user:")),
            (":SECRETMARK@", Some(":SECRETMARK")),
            ("tg-user:@", Some("tg-user:")),
        ];
        let (mut n, mut connects, mut direct) = (0, 0, 0);
        for (host, (userinfo, auth)) in ["127.0.0.1", "localhost"]
            .into_iter()
            .flat_map(|h| forms.iter().map(move |f| (h, *f)))
            .filter(|(h, (u, _))| *h == "localhost" || u.is_empty())
        {
            let dest = stub(StubMode::Close).await;
            let px = proxy(ProxyMode::Refuse, true).await;
            let value = format!("https://{userinfo}{host}:{}", px.addr.port());
            let egress = parse(&value);
            let (http, _) = provider_clients(&providers(), Some(&egress)).expect("clients");
            assert!(http.get(dest.url("https")).send().await.is_err());
            let seen = px.connects();
            assert_eq!(seen.len(), 1, "{host} {userinfo:?}");
            assert_eq!(
                proxy_authorization(&seen[0]),
                auth.map(basic),
                "{host} {userinfo:?}"
            );
            n += 1;
            connects += seen.len();
            direct += dest.connections();
        }
        assert_eq!(direct, 0);
        child_done(
            "https-forms",
            &format!("forms={n} connects={connects} direct={direct}"),
        );
    }

    /// With an `https://` proxy URL the first bytes the proxy reads are a TLS
    /// handshake record. Control: the same stub with `http://` reads
    /// `CONNECT`.
    #[tokio::test]
    async fn https_proxy_scheme_starts_with_a_tls_handshake() {
        for (scheme, tls) in [("https", true), ("http", false)] {
            let dest = stub(StubMode::Close).await;
            let px = proxy(ProxyMode::Refuse, false).await;
            let egress = parse(&px.url(scheme, ""));
            let (http, _) = provider_clients(&providers(), Some(&egress)).expect("clients");
            assert!(http.get(dest.url("https")).send().await.is_err());
            let heads = px.heads();
            assert_eq!(heads.len(), 1, "{scheme}");
            if tls {
                assert_eq!(heads[0][..2], [0x16, 0x03], "{scheme}: a TLS record");
            } else {
                assert!(heads[0].starts_with(b"CONNECT "), "{scheme}");
            }
        }
    }

    /// An `https://` proxy whose certificate is not trusted is refused in the
    /// TLS handshake, before `CONNECT` and its `Proxy-Authorization` are
    /// sent: a connect failure on both clients, and the proxy reads no head.
    /// This process does not trust the test CA. Control: a child that trusts
    /// it, sent to the same proxy, gets its `CONNECT` and credentials there.
    #[tokio::test(flavor = "multi_thread")]
    async fn an_untrusted_https_proxy_certificate_stops_the_credentials() {
        let dest = stub(StubMode::Close).await;
        let px = proxy(ProxyMode::Refuse, true).await;
        let value = px.url("https", "tg-user:SECRETMARK@");
        let egress = parse(&value);
        let (http, stream_http) = provider_clients(&providers(), Some(&egress)).expect("clients");
        for (name, client) in [("http", &http), ("stream_http", &stream_http)] {
            let err = client.get(dest.url("https")).send().await.expect_err(name);
            assert!(err.is_connect(), "{name}: {err:?}");
        }
        assert_eq!(px.connections(), 2);
        assert!(px.heads().is_empty(), "{:?}", px.heads());
        assert_eq!(dest.connections(), 0);

        let envs = [
            ("SSL_CERT_FILE", TEST_CA.to_owned()),
            ("TG_EGRESS_CHILD_SETTING", value),
            ("TG_EGRESS_CHILD_DEST_A", dest.url("https")),
        ];
        let counts =
            tokio::task::spawn_blocking(move || run_child(CHILD, "trusted-proxy", &envs, None))
                .await
                .expect("child joins");
        assert_eq!(counts, "sent=1");
        let connects = px.connects();
        assert_eq!(connects.len(), 1, "{connects:?}");
        assert_eq!(
            proxy_authorization(&connects[0]),
            Some(basic("tg-user:SECRETMARK"))
        );
        assert_eq!(dest.connections(), 0);
    }

    async fn trusted_proxy_child() {
        let egress = parse(&child_env("TG_EGRESS_CHILD_SETTING"));
        let (http, _) = provider_clients(&providers(), Some(&egress)).expect("clients");
        assert!(
            http.get(child_env("TG_EGRESS_CHILD_DEST_A"))
                .send()
                .await
                .is_err()
        );
        child_done("trusted-proxy", "sent=1");
    }

    /// Neither provider client follows a redirect, direct or through the
    /// proxy: the 302 comes back as the response and its target is never
    /// reached, so a request and its provider credentials are never resent
    /// to another host. Control: a client that follows redirects, sent to
    /// the same stub, reaches the target. The proxied row needs a TLS
    /// destination the client trusts, so it runs in a child with the test CA.
    #[tokio::test(flavor = "multi_thread")]
    async fn provider_clients_do_not_follow_redirects() {
        let target = stub(StubMode::Reply(http_reply("200 OK", "text/plain", "ok"))).await;
        let origin = stub(StubMode::Reply(redirect_to(&target))).await;
        let (http, stream_http) = provider_clients(&providers(), None).expect("clients");
        for (name, client) in [("http", &http), ("stream_http", &stream_http)] {
            let resp = client.get(origin.url("http")).send().await.expect(name);
            assert_eq!(resp.status(), reqwest::StatusCode::FOUND, "{name}");
        }
        assert_eq!(origin.requests(), 2);
        assert_eq!(target.connections(), 0);
        let following = reqwest::Client::builder()
            .no_proxy()
            .build()
            .expect("client");
        let resp = following
            .get(origin.url("http"))
            .send()
            .await
            .expect("control");
        assert_eq!(resp.status(), reqwest::StatusCode::OK, "control");
        assert_eq!(target.requests(), 1, "control reaches the target");

        let counts = tokio::task::spawn_blocking(|| {
            run_child(
                CHILD,
                "redirect",
                &[("SSL_CERT_FILE", TEST_CA.to_owned())],
                None,
            )
        })
        .await
        .expect("child joins");
        assert_eq!(counts, "redirected=2 followed=1 answered=3");
    }

    /// A `302 Found` whose `Location` is `target`, closing the connection.
    fn redirect_to(target: &super::testing::Stub) -> &'static [u8] {
        Box::leak(
            format!(
                "HTTP/1.1 302 Found\r\nLocation: {}/\r\nContent-Length: 0\r\n\
                 Connection: close\r\n\r\n",
                target.url("http")
            )
            .into_bytes()
            .into_boxed_slice(),
        )
    }

    async fn redirect_child() {
        let target = stub(StubMode::Reply(http_reply("200 OK", "text/plain", "ok"))).await;
        let dest = stub(StubMode::Close).await;
        let px = proxy(ProxyMode::Inspect(Some(redirect_to(&target))), false).await;
        let egress = parse(&px.url("http", ""));
        let (http, stream_http) = provider_clients(&providers(), Some(&egress)).expect("clients");
        let dest_url = format!("https://localhost:{}", dest.addr.port());
        let mut redirected = 0;
        for (name, client) in [("http", &http), ("stream_http", &stream_http)] {
            let resp = client.get(&dest_url).send().await.expect(name);
            assert_eq!(resp.status(), reqwest::StatusCode::FOUND, "{name}");
            redirected += 1;
        }
        assert_eq!(target.connections(), 0);
        let following = reqwest::Client::builder()
            .no_proxy()
            .proxy(reqwest::Proxy::https(px.url("http", "")).expect("proxy"))
            .build()
            .expect("client");
        let resp = following.get(&dest_url).send().await.expect("control");
        assert_eq!(resp.status(), reqwest::StatusCode::OK, "control");
        let followed = target.requests();
        assert_eq!(followed, 1, "control reaches the target");
        assert_eq!(dest.connections(), 0);
        child_done(
            "redirect",
            &format!(
                "redirected={redirected} followed={followed} answered={}",
                px.answered()
            ),
        );
    }

    /// The proxy's credentials reach it as `Proxy-Authorization`, inside TLS.
    /// Control: a different password gives a value that is not equal.
    #[tokio::test(flavor = "multi_thread")]
    async fn credentials_reach_the_proxy_as_proxy_authorization() {
        let counts = tokio::task::spawn_blocking(|| {
            run_child(
                CHILD,
                "credentials",
                &[("SSL_CERT_FILE", TEST_CA.to_owned())],
                None,
            )
        })
        .await
        .expect("child joins");
        assert_eq!(counts, "connects=2 equal=1 unequal=1");
    }

    async fn credentials_child() {
        let want = basic("tg-user:SECRETMARK");
        let mut equal = 0;
        let mut unequal = 0;
        let mut connects = 0;
        for password in ["SECRETMARK", "OTHERMARK"] {
            let dest = stub(StubMode::Close).await;
            let px = proxy(ProxyMode::Refuse, true).await;
            let egress = parse(&px.url("https", &format!("tg-user:{password}@")));
            let (http, _) = provider_clients(&providers(), Some(&egress)).expect("clients");
            assert!(http.get(dest.url("https")).send().await.is_err());
            let seen = px.connects();
            assert_eq!(seen.len(), 1);
            connects += 1;
            let got = proxy_authorization(&seen[0]).expect("Proxy-Authorization sent");
            if password == "SECRETMARK" {
                assert_eq!(got, want);
                equal += 1;
            } else {
                assert_ne!(got, want);
                unequal += 1;
            }
        }
        child_done(
            "credentials",
            &format!("connects={connects} equal={equal} unequal={unequal}"),
        );
    }

    /// `Display`, `Debug` and the clients' `Debug` never show the user name
    /// or password. Control: the same output shows the host and port.
    #[test]
    fn egress_proxy_display_debug_and_client_debug_never_show_credentials() {
        let egress = parse("https://tg-user:SECRETMARK@127.0.0.1:3128");
        let (http, stream_http) = provider_clients(&providers(), Some(&egress)).expect("clients");
        let b64 = basic("tg-user:SECRETMARK");
        let b64 = b64.trim_start_matches("Basic ");
        for (what, out) in [
            ("Display", format!("{egress}")),
            ("Debug", format!("{egress:?}")),
            ("http Debug", format!("{http:?}")),
            ("stream_http Debug", format!("{stream_http:?}")),
        ] {
            for marker in ["tg-user", "SECRETMARK", b64] {
                assert!(!out.contains(marker), "{what} shows {marker}: {out}");
            }
            assert!(out.contains("127.0.0.1:3128"), "{what}: {out}");
        }
        assert_eq!(format!("{egress}"), "https://127.0.0.1:3128");
        assert_eq!(format!("{egress:?}"), "https://127.0.0.1:3128");
    }

    /// The parse table, steps 1 to 8. Every refusal names the setting and
    /// never contains the value or any distinctive part of it. Control: the
    /// accepted rows parse, to the expected display and credential flag.
    #[test]
    fn egress_proxy_parse_accepts_and_refuses() {
        assert!(EgressProxy::parse("").expect("empty").is_none());
        let accepted: [(&str, &str, bool); 13] = [
            (
                "http://tgproxy.test:3128",
                "http://tgproxy.test:3128",
                false,
            ),
            (
                "http://tgproxy.test:3128/",
                "http://tgproxy.test:3128",
                false,
            ),
            (
                "https://tgproxy.test:443",
                "https://tgproxy.test:443",
                false,
            ),
            ("http://tgproxy.test:80", "http://tgproxy.test:80", false),
            ("http://tgproxy.test:1", "http://tgproxy.test:1", false),
            ("https://[::1]:3128", "https://[::1]:3128", false),
            ("https://10.0.0.5:3128", "https://10.0.0.5:3128", false),
            (
                "https://TGPROXY.test:3128",
                "https://tgproxy.test:3128",
                false,
            ),
            (
                "https://tg-user:SECRETMARK@tgproxy.test:3128",
                "https://tgproxy.test:3128",
                true,
            ),
            (
                "https://tg-user@tgproxy.test:3128",
                "https://tgproxy.test:3128",
                true,
            ),
            (
                "https://:SECRETMARK@tgproxy.test:3128",
                "https://tgproxy.test:3128",
                true,
            ),
            (
                "https://tg-user:@tgproxy.test:3128",
                "https://tgproxy.test:3128",
                true,
            ),
            (
                "https://tg-user:SECRETMARK@[::1]:3128",
                "https://[::1]:3128",
                true,
            ),
        ];
        for (value, display, credentials) in accepted {
            let p = parse(value);
            assert_eq!(format!("{p}"), display, "{value}");
            assert_eq!(p.has_credentials(), credentials, "{value}");
        }
        let refused: [(&str, &str); 38] = [
            (" https://tgproxy.test:3128", "Whitespace"),
            ("https://tgproxy.test:3128\n", "Whitespace"),
            ("https://tgproxy.test:\t3128", "Whitespace"),
            ("https://tgproxy.test:3128\u{0}", "Whitespace"),
            ("https:tgproxy.test:3128", "Prefix"),
            ("https:\\\\tgproxy.test:3128", "Prefix"),
            ("HTTPS://tgproxy.test:3128", "Prefix"),
            ("Https://tgproxy.test:3128", "Prefix"),
            ("https:tg-user:SECRETMARK@tgproxy.test:3128", "Prefix"),
            ("https:/tg-user:SECRETMARK@tgproxy.test:3128", "Prefix"),
            ("https:\\tg-user:SECRETMARK@tgproxy.test:3128", "Prefix"),
            ("https:///tgproxy.test:3128", "Prefix"),
            ("https://\\tgproxy.test:3128", "Prefix"),
            ("https://tgproxy.test\\:3128", "Prefix"),
            ("tgproxy.test:3128", "Prefix"),
            ("socks5://tgproxy.test:1080", "Prefix"),
            ("ftp://tgproxy.test:21", "Prefix"),
            ("https://", "NotAUrl"),
            ("https://tgproxy.test:99999", "NotAUrl"),
            (
                "http://tg-user:SECRETMARK@tgproxy.test:3128",
                "CredentialsOverHttp",
            ),
            ("http://tg-user@tgproxy.test:3128", "CredentialsOverHttp"),
            ("http://@tgproxy.test:3128", "EmptyUserInfo"),
            ("https://@tgproxy.test:3128", "EmptyUserInfo"),
            ("https://:@tgproxy.test:3128", "EmptyUserInfo"),
            ("https://@tgproxy.test:3128/", "EmptyUserInfo"),
            ("https://tg-user:SECRETMARK@tgproxy.test", "Port"),
            ("https://tgproxy.test", "Port"),
            ("https://[::1]", "Port"),
            ("https://tgproxy.test:", "Port"),
            ("https://tgproxy.test:0", "Port"),
            ("http://tgproxy.test:0", "Port"),
            ("https://tg-user:SECRETMARK@tgproxy.test:0", "Port"),
            ("https://tgproxy.test:3128/path", "NotOnlyHostAndPort"),
            ("https://tgproxy.test:3128//", "NotOnlyHostAndPort"),
            ("https://tgproxy.test:3128?", "NotOnlyHostAndPort"),
            ("https://tgproxy.test:3128?q=1", "NotOnlyHostAndPort"),
            ("https://tgproxy.test:3128#f", "NotOnlyHostAndPort"),
            (
                "https://tg-user:SECRETMARK@tgproxy.test:3128/x",
                "NotOnlyHostAndPort",
            ),
        ];
        for (value, variant) in refused {
            let err = match EgressProxy::parse(value) {
                Err(e) => e,
                Ok(p) => panic!("{value:?} accepted as {p:?}"),
            };
            assert_eq!(format!("{err:?}"), variant, "{value:?}");
            let msg = err.to_string();
            assert!(msg.contains("TOLLGATE_PROVIDERS__EGRESS_PROXY"), "{msg}");
            for part in [value.trim(), "tgproxy", "SECRETMARK", "tg-user"] {
                assert!(!msg.contains(part), "{value:?}: {msg}");
            }
        }
    }

    /// The hand-off check runs hyper-util's own matcher on the exact string
    /// reqwest passes. Control: a URL against its own expected tuple passes.
    #[test]
    fn handoff_check_refuses_a_matcher_disagreement() {
        let plain = reqwest::Url::parse("https://tgproxy.test:3128").unwrap();
        let creds = reqwest::Url::parse("https://tg-user:SECRETMARK@[::1]:3128").unwrap();
        assert!(handoff_agrees(&plain, "https", "tgproxy.test", 3128, false));
        assert!(handoff_agrees(&creds, "https", "[::1]", 3128, true));
        let socks = reqwest::Url::parse("socks5://tgproxy.test:1080").unwrap();
        assert!(!handoff_agrees(
            &socks,
            "https",
            "tgproxy.test",
            1080,
            false
        ));
        assert!(!handoff_agrees(&plain, "https", "other.test", 3128, false));
        assert!(!handoff_agrees(
            &plain,
            "https",
            "tgproxy.test",
            3129,
            false
        ));
        assert!(!handoff_agrees(&plain, "https", "tgproxy.test", 3128, true));
        assert!(!handoff_agrees(&creds, "https", "[::1]", 3128, false));
    }

    /// The metadata request goes direct while a proxy is set, on both
    /// clients. Control: the proxy count is 0 and the metadata stub's 1 per
    /// fetch.
    #[tokio::test]
    async fn metadata_request_is_not_proxied() {
        let metadata = stub(StubMode::Reply(token_reply())).await;
        let px = proxy(ProxyMode::Refuse, false).await;
        let egress = parse(&px.url("http", ""));
        let (http, stream_http) = provider_clients(&providers(), Some(&egress)).expect("clients");
        for (n, client) in [&http, &stream_http].into_iter().enumerate() {
            let token = TokenSource::new(String::new())
                .with_metadata_url(format!("{}/token", metadata.url("http")))
                .token(client)
                .await
                .expect("metadata answers");
            assert_eq!(token, "tok");
            assert_eq!(metadata.requests(), n + 1);
        }
        assert_eq!(px.connections(), 0);
    }

    #[test]
    fn provider_connect_timeout_is_ten_seconds() {
        assert_eq!(PROVIDER_CONNECT_TIMEOUT, Duration::from_secs(10));
    }

    /// The child half of `silent_proxy_fails_as_connect_and_releases`: a
    /// proxy that completes `CONNECT`, after which the destination (the
    /// proxy's own TLS end, trusted through the test CA) reads the whole
    /// request and closes without answering. The provider's buffered path
    /// classifies that as possibly billed.
    async fn read_then_close_child() {
        use crate::provider::{Provider, ProviderError};
        let dest = stub(StubMode::Close).await;
        let px = proxy(ProxyMode::Inspect(None), false).await;
        let egress = parse(&px.url("http", ""));
        // The production connect timeout: a shorter one can expire during the
        // TLS handshake on a loaded machine, which is a connect failure.
        let (http, stream_http) = provider_clients(&providers(), Some(&egress)).expect("clients");
        let provider = crate::providers::OpenAiProvider::custom(
            http,
            stream_http,
            dest.url("https"),
            "test-key".to_owned(),
        );
        let body = r#"{"model":"m","max_tokens":10,"messages":[{"role":"user","content":"hi"}]}"#;
        let parsed = provider
            .parse_request("chat/completions", body)
            .expect("parses");
        let class = match provider.forward("chat/completions", body, &parsed).await {
            Err(ProviderError::MeteringFailed(_)) => "metering_failed",
            Err(ProviderError::Upstream(_)) => "upstream",
            Err(_) => "other_error",
            Ok(_) => "ok",
        };
        assert_eq!(class, "metering_failed");
        assert_eq!(dest.connections(), 0);
        child_done(
            "read-then-close",
            &format!("class={class} requests={}", px.inspected()),
        );
    }
}

#[cfg(test)]
mod build_error_tests {
    /// Without a proxy the client's build error cannot carry one, so its cause
    /// is kept; with a proxy it is replaced by fixed text. Control: the same
    /// error with a proxy set loses the marker.
    #[test]
    fn client_build_error_keeps_the_cause_only_without_a_proxy() {
        let cause = || std::io::Error::other("CAUSEMARK");
        let direct = format!("{:#}", super::client_build_error(cause(), false));
        assert!(direct.contains("CAUSEMARK"), "{direct}");
        assert!(
            direct.contains("building the provider HTTP clients failed"),
            "{direct}"
        );
        let proxied = format!("{:#}", super::client_build_error(cause(), true));
        assert!(!proxied.contains("CAUSEMARK"), "{proxied}");
        assert!(proxied.contains("the cause is not shown"), "{proxied}");
    }
}
