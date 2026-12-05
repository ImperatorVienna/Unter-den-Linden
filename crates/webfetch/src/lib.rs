//! Standalone, SSRF-guarded HTTP(S) content retrieval.
//!
//! The engine exposes this backend through a chat/work `webfetch` tool. The
//! ToolRouter obtains exact-URL permission before the adapter calls this crate;
//! this crate independently validates every target and redirect.

use reqwest::{dns, header, redirect::Policy, Client, StatusCode};
use std::{
    fmt,
    future::Future,
    net::{IpAddr, Ipv4Addr, Ipv6Addr, SocketAddr},
    time::Duration,
};
use url::{Host, Url};

pub const MAX_RESPONSE_BYTES: usize = 5 * 1024 * 1024;
pub const MAX_URL_BYTES: usize = 8 * 1024;
pub const DEFAULT_TIMEOUT: Duration = Duration::from_secs(30);
pub const MAX_TIMEOUT: Duration = Duration::from_secs(120);
const MAX_REDIRECTS: usize = 5;
const MAX_RESOLVED_ADDRESSES: usize = 64;
const CONNECT_TIMEOUT: Duration = Duration::from_secs(10);

#[derive(Clone, Copy, Debug, Default, Eq, PartialEq)]
pub enum Format {
    Text,
    #[default]
    Markdown,
    Html,
}

#[derive(Clone, Debug)]
pub struct FetchRequest {
    pub url: String,
    pub format: Format,
    pub timeout: Duration,
}

impl FetchRequest {
    pub fn new(url: impl Into<String>) -> Self {
        Self {
            url: url.into(),
            format: Format::default(),
            timeout: DEFAULT_TIMEOUT,
        }
    }
}

#[derive(Clone, Debug, Eq, PartialEq)]
pub struct FetchResponse {
    pub url: String,
    pub content_type: String,
    pub format: Format,
    pub output: String,
}

/// Fixed error categories never include the URL (whose query may contain a
/// secret), response body, DNS records, or transport diagnostics.
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub enum FetchError {
    InvalidUrl,
    InvalidTimeout,
    UnsafeTarget,
    Resolve,
    ClientSetup,
    Transport,
    Timeout,
    RedirectLimit,
    HttpStatus(u16),
    TooLarge,
    UnsupportedMedia,
    UnsupportedEncoding,
    InvalidUtf8,
}

impl fmt::Display for FetchError {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        let description = match self {
            Self::InvalidUrl => "invalid web URL",
            Self::InvalidTimeout => "invalid web request timeout",
            Self::UnsafeTarget => "web target is not publicly routable",
            Self::Resolve => "web target DNS lookup failed",
            Self::ClientSetup => "web HTTP client could not be initialized",
            Self::Transport => "web request failed",
            Self::Timeout => "web request timed out",
            Self::RedirectLimit => "web redirect limit exceeded",
            Self::HttpStatus(_) => "web server returned an unsuccessful status",
            Self::TooLarge => "web response exceeds the size limit",
            Self::UnsupportedMedia => "web response media type is unsupported",
            Self::UnsupportedEncoding => "web response encoding is unsupported",
            Self::InvalidUtf8 => "web response is not valid UTF-8",
        };
        f.write_str(description)
    }
}

impl std::error::Error for FetchError {}

trait Resolver: Send + Sync {
    fn resolve(
        &self,
        host: &str,
        port: u16,
    ) -> impl Future<Output = Result<Vec<SocketAddr>, FetchError>> + Send;
}

struct SystemResolver;

impl Resolver for SystemResolver {
    async fn resolve(&self, host: &str, port: u16) -> Result<Vec<SocketAddr>, FetchError> {
        tokio::net::lookup_host((host, port))
            .await
            .map(|addresses| addresses.collect())
            .map_err(|_| FetchError::Resolve)
    }
}

/// Production fetcher. Each request uses a fresh client with environment
/// proxies disabled and DNS pinned to the addresses checked for that hop.
pub struct WebFetcher {
    inner: Fetcher<SystemResolver>,
}

impl Default for WebFetcher {
    fn default() -> Self {
        Self::new()
    }
}

impl WebFetcher {
    pub fn new() -> Self {
        Self {
            inner: Fetcher {
                resolver: SystemResolver,
                allow_test_loopback: false,
            },
        }
    }

    pub async fn fetch(&self, request: &FetchRequest) -> Result<FetchResponse, FetchError> {
        self.inner.fetch(request).await
    }
}

struct Fetcher<R> {
    resolver: R,
    // Never set in production; permits only loopback in local fake-server tests.
    allow_test_loopback: bool,
}

impl<R: Resolver> Fetcher<R> {
    async fn fetch(&self, request: &FetchRequest) -> Result<FetchResponse, FetchError> {
        if request.timeout.is_zero() || request.timeout > MAX_TIMEOUT {
            return Err(FetchError::InvalidTimeout);
        }
        if request.url.len() > MAX_URL_BYTES {
            return Err(FetchError::InvalidUrl);
        }
        let url = Url::parse(&request.url).map_err(|_| FetchError::InvalidUrl)?;
        tokio::time::timeout(request.timeout, self.fetch_bounded(url, request.format))
            .await
            .map_err(|_| FetchError::Timeout)?
    }

    async fn fetch_bounded(
        &self,
        mut url: Url,
        format: Format,
    ) -> Result<FetchResponse, FetchError> {
        for hop in 0..=MAX_REDIRECTS {
            let (host, addresses) = self.resolve_checked(&url).await?;
            // One client per hop means no connection pool can silently reuse a
            // socket for a different origin or a newly resolved private IP.
            let http = Client::builder()
                .no_proxy()
                .redirect(Policy::none())
                .connect_timeout(CONNECT_TIMEOUT)
                .dns_resolver(PinnedResolver { host, addresses })
                .build()
                .map_err(|_| FetchError::ClientSetup)?;
            let response = http
                .get(url.clone())
                .header(header::ACCEPT, accept_header(format))
                .header(header::ACCEPT_ENCODING, "identity")
                .header(header::USER_AGENT, "Linden-WebFetch/0.1")
                .send()
                .await
                .map_err(transport_error)?;
            if matches!(
                response.status(),
                StatusCode::MOVED_PERMANENTLY
                    | StatusCode::FOUND
                    | StatusCode::SEE_OTHER
                    | StatusCode::TEMPORARY_REDIRECT
                    | StatusCode::PERMANENT_REDIRECT
            ) {
                if hop == MAX_REDIRECTS {
                    return Err(FetchError::RedirectLimit);
                }
                let location = response
                    .headers()
                    .get(header::LOCATION)
                    .ok_or(FetchError::InvalidUrl)?
                    .to_str()
                    .map_err(|_| FetchError::InvalidUrl)?;
                let next = url.join(location).map_err(|_| FetchError::InvalidUrl)?;
                if next.as_str().len() > MAX_URL_BYTES {
                    return Err(FetchError::InvalidUrl);
                }
                if url.scheme() == "https" && next.scheme() == "http" {
                    return Err(FetchError::UnsafeTarget);
                }
                url = next;
                continue;
            }
            if !response.status().is_success() {
                return Err(FetchError::HttpStatus(response.status().as_u16()));
            }
            if response
                .content_length()
                .is_some_and(|len| len > MAX_RESPONSE_BYTES as u64)
            {
                return Err(FetchError::TooLarge);
            }
            if response
                .headers()
                .get(header::CONTENT_ENCODING)
                .is_some_and(|value| value != "identity")
            {
                return Err(FetchError::UnsupportedEncoding);
            }
            let content_type = response
                .headers()
                .get(header::CONTENT_TYPE)
                .ok_or(FetchError::UnsupportedMedia)?
                .to_str()
                .map_err(|_| FetchError::UnsupportedMedia)?
                .to_owned();
            let html = validate_content_type(&content_type)?;
            let mut response = response;
            let mut bytes = Vec::new();
            while let Some(chunk) = response.chunk().await.map_err(transport_error)? {
                if chunk.len() > MAX_RESPONSE_BYTES.saturating_sub(bytes.len()) {
                    return Err(FetchError::TooLarge);
                }
                bytes.extend_from_slice(&chunk);
            }
            let content = String::from_utf8(bytes).map_err(|_| FetchError::InvalidUtf8)?;
            let output = if html && format != Format::Html {
                extract_html_text(&content)?
            } else {
                content
            };
            return Ok(FetchResponse {
                url: url.into(),
                content_type,
                format,
                output,
            });
        }
        Err(FetchError::RedirectLimit)
    }

    async fn resolve_checked(&self, url: &Url) -> Result<(String, Vec<SocketAddr>), FetchError> {
        let (host, addresses) = checked_url_host(url)?;
        let port = url.port_or_known_default().ok_or(FetchError::InvalidUrl)?;
        let addresses = match addresses {
            Some(ip) => vec![SocketAddr::new(ip, port)],
            None => self.resolver.resolve(&host, port).await?,
        };
        if addresses.is_empty()
            || addresses.len() > MAX_RESOLVED_ADDRESSES
            || addresses.iter().any(|address| {
                !is_public_address(address.ip())
                    && !(self.allow_test_loopback && address.ip().is_loopback())
            })
        {
            return Err(FetchError::UnsafeTarget);
        }
        let pinned = addresses
            .into_iter()
            .map(|address| SocketAddr::new(address.ip(), port))
            .collect();
        Ok((host, pinned))
    }
}

fn transport_error(error: reqwest::Error) -> FetchError {
    if error.is_timeout() {
        FetchError::Timeout
    } else {
        FetchError::Transport
    }
}

/// Reqwest must never fall back to the host resolver after our address check.
/// A spelling mismatch (including a trailing dot) fails the request closed.
struct PinnedResolver {
    host: String,
    addresses: Vec<SocketAddr>,
}

impl dns::Resolve for PinnedResolver {
    fn resolve(&self, name: dns::Name) -> dns::Resolving {
        if !name.as_str().eq_ignore_ascii_case(&self.host) {
            return Box::pin(std::future::ready(Err(Box::new(std::io::Error::other(
                "unapproved DNS name",
            ))
                as Box<dyn std::error::Error + Send + Sync>)));
        }
        let addresses: dns::Addrs = Box::new(self.addresses.clone().into_iter());
        Box::pin(std::future::ready(Ok(addresses)))
    }
}

fn checked_url_host(url: &Url) -> Result<(String, Option<IpAddr>), FetchError> {
    if !matches!(url.scheme(), "http" | "https")
        || !url.username().is_empty()
        || url.password().is_some()
        || url.fragment().is_some()
    {
        return Err(FetchError::InvalidUrl);
    }
    match url.host() {
        Some(Host::Ipv4(ip)) => Ok((ip.to_string(), Some(IpAddr::V4(ip)))),
        Some(Host::Ipv6(ip)) => Ok((ip.to_string(), Some(IpAddr::V6(ip)))),
        Some(Host::Domain(name)) => {
            // Retain the exact URL host for the reqwest DNS override. A
            // trailing dot is significant to its resolver lookup; trimming it
            // here would silently undo DNS pinning for that URL form.
            let checked_name = name.trim_end_matches('.');
            if checked_name.is_empty()
                || name.len() > 253
                || checked_name == "localhost"
                || checked_name == "metadata"
                || checked_name == "instance-data"
                || [
                    ".localhost",
                    ".local",
                    ".internal",
                    ".invalid",
                    ".test",
                    ".example",
                ]
                .iter()
                .any(|suffix| checked_name.ends_with(suffix))
            {
                return Err(FetchError::UnsafeTarget);
            }
            Ok((name.to_owned(), None))
        }
        None => Err(FetchError::InvalidUrl),
    }
}

fn is_public_address(ip: IpAddr) -> bool {
    match ip {
        IpAddr::V4(ip) => is_public_ipv4(ip),
        IpAddr::V6(ip) => is_public_ipv6(ip),
    }
}

fn is_public_ipv4(ip: Ipv4Addr) -> bool {
    let value = u32::from(ip);
    // IANA special-use ranges: this intentionally blocks a few routable
    // exceptions rather than accidentally allowing a private/reserved range.
    const RESERVED: &[(u32, u8)] = &[
        (0x0000_0000, 8),  // current network
        (0x0a00_0000, 8),  // RFC1918
        (0x6440_0000, 10), // shared address space
        (0x7f00_0000, 8),  // loopback
        (0xa9fe_0000, 16), // link-local, cloud metadata
        (0xac10_0000, 12), // RFC1918
        (0xc000_0000, 24), // IETF protocol assignments
        (0xc000_0200, 24), // documentation
        (0xc058_6300, 24), // deprecated 6to4 relay
        (0xc0a8_0000, 16), // RFC1918
        (0xc612_0000, 15), // benchmarking
        (0xc633_6400, 24), // documentation
        (0xcb00_7100, 24), // documentation
        (0xe000_0000, 4),  // multicast
        (0xf000_0000, 4),  // reserved/broadcast
    ];
    !RESERVED.iter().any(|(network, bits)| {
        let mask = u32::MAX << (32 - bits);
        value & mask == *network
    })
}

fn is_public_ipv6(ip: Ipv6Addr) -> bool {
    if let Some(v4) = ip.to_ipv4_mapped() {
        return is_public_ipv4(v4);
    }
    let value = u128::from(ip);
    // Only currently allocated global unicast, then remove transition and
    // documentation assignments that may tunnel to otherwise blocked IPv4.
    if value >> 125 != 0b001 {
        return false;
    }
    const RESERVED: &[(u128, u8)] = &[
        (0x2001_0000_0000_0000_0000_0000_0000_0000, 23),
        (0x2001_0db8_0000_0000_0000_0000_0000_0000, 32),
        (0x2002_0000_0000_0000_0000_0000_0000_0000, 16),
        (0x3fff_0000_0000_0000_0000_0000_0000_0000, 20),
    ];
    !RESERVED.iter().any(|(network, bits)| {
        let mask = u128::MAX << (128 - bits);
        value & mask == *network
    })
}

fn accept_header(format: Format) -> &'static str {
    match format {
        Format::Markdown => "text/markdown, text/plain;q=0.9, text/html;q=0.8",
        Format::Text => "text/plain, text/markdown;q=0.9, text/html;q=0.8",
        Format::Html => "text/html, text/plain;q=0.8, text/markdown;q=0.7",
    }
}

fn validate_content_type(content_type: &str) -> Result<bool, FetchError> {
    let mut parts = content_type.split(';');
    let media = parts.next().unwrap_or_default().trim().to_ascii_lowercase();
    let textual = media.starts_with("text/")
        || matches!(
            media.as_str(),
            "application/json"
                | "application/ld+json"
                | "application/xml"
                | "application/xhtml+xml"
                | "application/javascript"
                | "application/ecmascript"
        )
        || media.ends_with("+json")
        || media.ends_with("+xml");
    if !textual {
        return Err(FetchError::UnsupportedMedia);
    }
    for part in parts {
        let part = part.trim();
        if let Some((name, value)) = part.split_once('=') {
            if name.trim().eq_ignore_ascii_case("charset")
                && !matches!(
                    value.trim().trim_matches('"').to_ascii_lowercase().as_str(),
                    "utf-8" | "utf8"
                )
            {
                return Err(FetchError::UnsupportedEncoding);
            }
        }
    }
    Ok(matches!(
        media.as_str(),
        "text/html" | "application/xhtml+xml"
    ))
}

/// Deliberately minimal extraction: skips markup/script-like elements, turns
/// block tags into line breaks and decodes a small safe entity set. Markdown
/// output is plain text with paragraph breaks, not full HTML-to-Markdown.
fn extract_html_text(html: &str) -> Result<String, FetchError> {
    let mut output = String::new();
    let mut index = 0;
    let mut skip: Option<String> = None;
    while index < html.len() {
        if html[index..].starts_with("<!--") {
            if let Some(end) = html[index + 4..].find("-->") {
                index += end + 7;
                continue;
            }
            break;
        }
        if html.as_bytes()[index] == b'<' {
            if let Some(end) = html[index..].find('>') {
                let raw = html[index + 1..index + end].trim();
                let closing = raw.starts_with('/');
                let name = raw
                    .trim_start_matches('/')
                    .split(|ch: char| ch.is_whitespace() || ch == '/')
                    .next()
                    .unwrap_or_default()
                    .to_ascii_lowercase();
                index += end + 1;
                if skip.as_deref() == Some(name.as_str()) && closing {
                    skip = None;
                } else if skip.is_none() {
                    if !closing
                        && matches!(
                            name.as_str(),
                            "script" | "style" | "noscript" | "iframe" | "object" | "embed"
                        )
                    {
                        skip = Some(name);
                    } else if matches!(
                        name.as_str(),
                        "p" | "br"
                            | "div"
                            | "li"
                            | "section"
                            | "article"
                            | "h1"
                            | "h2"
                            | "h3"
                            | "h4"
                            | "h5"
                            | "h6"
                            | "tr"
                            | "blockquote"
                    ) {
                        push_line_break(&mut output)?;
                    }
                }
                continue;
            }
        }
        let next = html[index..]
            .find('<')
            .map(|offset| index + offset)
            .filter(|next| *next > index)
            .unwrap_or(html.len());
        if skip.is_none() {
            push_text(&mut output, &html[index..next])?;
        }
        index = next;
    }
    Ok(output.trim().to_owned())
}

fn push_line_break(output: &mut String) -> Result<(), FetchError> {
    if !output.is_empty() && !output.ends_with('\n') {
        push_limited(output, "\n")?;
    }
    Ok(())
}

fn push_text(output: &mut String, text: &str) -> Result<(), FetchError> {
    let mut chars = text.chars().peekable();
    while let Some(ch) = chars.next() {
        let decoded = if ch == '&' {
            let mut candidate = String::new();
            let mut terminated = false;
            while candidate.len() < 12 {
                match chars.peek().copied() {
                    Some(';') => {
                        chars.next();
                        terminated = true;
                        break;
                    }
                    Some(next) if next.is_ascii_alphanumeric() || next == '#' => {
                        candidate.push(next);
                        chars.next();
                    }
                    _ => break,
                }
            }
            if terminated {
                match candidate.as_str() {
                    "amp" => "&".to_owned(),
                    "lt" => "<".to_owned(),
                    "gt" => ">".to_owned(),
                    "quot" => "\"".to_owned(),
                    "apos" => "'".to_owned(),
                    "nbsp" => " ".to_owned(),
                    _ => decode_numeric_entity(&candidate)
                        .unwrap_or_else(|| format!("&{candidate};")),
                }
            } else {
                format!("&{candidate}")
            }
        } else {
            ch.to_string()
        };
        for part in decoded.chars() {
            if part.is_whitespace() {
                if !output.is_empty() && !output.ends_with(' ') && !output.ends_with('\n') {
                    push_limited(output, " ")?;
                }
            } else {
                let mut buffer = [0; 4];
                push_limited(output, part.encode_utf8(&mut buffer))?;
            }
        }
    }
    Ok(())
}

fn decode_numeric_entity(candidate: &str) -> Option<String> {
    let number = candidate.strip_prefix('#')?;
    let (radix, digits) = if let Some(hex) = number
        .strip_prefix('x')
        .or_else(|| number.strip_prefix('X'))
    {
        (16, hex)
    } else {
        (10, number)
    };
    let value = u32::from_str_radix(digits, radix).ok()?;
    let ch = char::from_u32(value)?;
    (!ch.is_control()).then(|| ch.to_string())
}

fn push_limited(output: &mut String, text: &str) -> Result<(), FetchError> {
    if text.len() > MAX_RESPONSE_BYTES.saturating_sub(output.len()) {
        return Err(FetchError::TooLarge);
    }
    output.push_str(text);
    Ok(())
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::{
        collections::VecDeque,
        sync::{Arc, Mutex},
    };
    use tokio::{
        io::{AsyncReadExt, AsyncWriteExt},
        net::TcpListener,
        task::JoinHandle,
    };

    struct FakeResolver {
        answers: Arc<Mutex<VecDeque<Vec<SocketAddr>>>>,
    }

    impl FakeResolver {
        fn new(answers: Vec<Vec<SocketAddr>>) -> Self {
            Self {
                answers: Arc::new(Mutex::new(answers.into())),
            }
        }
    }

    impl Resolver for FakeResolver {
        async fn resolve(&self, _host: &str, _port: u16) -> Result<Vec<SocketAddr>, FetchError> {
            self.answers
                .lock()
                .unwrap()
                .pop_front()
                .ok_or(FetchError::Resolve)
        }
    }

    fn test_fetcher(answers: Vec<Vec<SocketAddr>>) -> Fetcher<FakeResolver> {
        Fetcher {
            resolver: FakeResolver::new(answers),
            allow_test_loopback: true,
        }
    }

    fn loopback(port: u16) -> SocketAddr {
        SocketAddr::from(([127, 0, 0, 1], port))
    }

    async fn local_server(responses: Vec<Vec<u8>>) -> (u16, JoinHandle<Vec<String>>) {
        let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let port = listener.local_addr().unwrap().port();
        let task = tokio::spawn(async move {
            let mut requests = Vec::new();
            for response in responses {
                let (mut socket, _) = listener.accept().await.unwrap();
                let mut request = Vec::new();
                let mut buffer = [0; 8192];
                loop {
                    let count = socket.read(&mut buffer).await.unwrap();
                    if count == 0 {
                        break;
                    }
                    request.extend_from_slice(&buffer[..count]);
                    if request.windows(4).any(|item| item == b"\r\n\r\n") {
                        break;
                    }
                }
                requests.push(String::from_utf8(request).unwrap());
                let _ = socket.write_all(&response).await;
            }
            requests
        });
        (port, task)
    }

    fn raw_response(status: &str, headers: &str, body: &[u8]) -> Vec<u8> {
        let mut response = format!("HTTP/1.1 {status}\r\n{headers}\r\n").into_bytes();
        response.extend_from_slice(body);
        response
    }

    #[test]
    fn blocks_reserved_addresses_and_allows_public_unicast() {
        for address in [
            "0.0.0.0",
            "10.2.3.4",
            "100.100.100.200",
            "127.0.0.1",
            "169.254.169.254",
            "172.16.0.1",
            "192.0.0.1",
            "192.0.2.1",
            "192.168.1.2",
            "198.19.0.1",
            "198.51.100.2",
            "203.0.113.3",
            "224.0.0.1",
            "255.255.255.255",
            "::",
            "::1",
            "::ffff:127.0.0.1",
            "64:ff9b::169.254.169.254",
            "2001:db8::1",
            "2002:7f00:1::1",
            "fc00::1",
            "fe80::1",
            "ff02::1",
            "3fff::1",
        ] {
            assert!(!is_public_address(address.parse().unwrap()), "{address}");
        }
        for address in ["1.1.1.1", "8.8.8.8", "2001:4860:4860::8888"] {
            assert!(is_public_address(address.parse().unwrap()), "{address}");
        }
    }

    #[tokio::test]
    async fn rejects_bad_schemes_credentials_local_names_and_ip_obfuscation() {
        let fetcher = WebFetcher::new();
        for url in [
            "file:///etc/passwd",
            "ftp://example.org/file",
            "http://user:pass@example.org/",
            "http://localhost/",
            "http://x.localhost/",
            "http://metadata.google.internal/",
            "http://127.0.0.1/",
            "http://2130706433/",
            "http://0177.0.0.1/",
            "http://169.254.169.254/latest/meta-data/",
            "http://[::1]/",
        ] {
            let error = fetcher.fetch(&FetchRequest::new(url)).await.unwrap_err();
            assert!(
                matches!(error, FetchError::InvalidUrl | FetchError::UnsafeTarget),
                "{url}: {error:?}"
            );
        }
    }

    #[tokio::test]
    async fn mixed_dns_answers_fail_closed_before_network() {
        let fetcher = test_fetcher(vec![vec![
            SocketAddr::from(([8, 8, 8, 8], 80)),
            SocketAddr::from(([10, 0, 0, 1], 80)),
        ]]);
        let error = fetcher
            .fetch(&FetchRequest::new("http://docs.example.org/"))
            .await
            .unwrap_err();
        assert_eq!(error, FetchError::UnsafeTarget);
    }

    #[tokio::test]
    async fn pins_checked_dns_and_does_not_send_credentials() {
        let body = b"hello world";
        let (port, server) = local_server(vec![raw_response(
            "200 OK",
            "Content-Type: text/plain; charset=utf-8\r\nContent-Length: 11\r\n",
            body,
        )])
        .await;
        let fetcher = test_fetcher(vec![vec![loopback(port)]]);
        let result = fetcher
            .fetch(&FetchRequest::new(format!(
                "http://docs.example.org:{port}/page"
            )))
            .await
            .unwrap();
        assert_eq!(result.output, "hello world");
        assert_eq!(result.format, Format::Markdown);
        let requests = server.await.unwrap();
        let request = requests.first().unwrap().to_ascii_lowercase();
        assert!(request.contains("host: docs.example.org:"));
        assert!(!request.contains("authorization:"));
        assert!(!request.contains("cookie:"));
        assert!(!request.contains("proxy-authorization:"));
        assert!(request.contains("accept-encoding: identity"));
    }

    #[tokio::test]
    async fn redirect_to_metadata_is_rejected_before_second_connection() {
        let (port, server) = local_server(vec![raw_response(
            "302 Found",
            "Location: http://169.254.169.254/latest/meta-data/\r\nContent-Length: 0\r\n",
            b"",
        )])
        .await;
        let fetcher = test_fetcher(vec![vec![loopback(port)]]);
        let error = fetcher
            .fetch(&FetchRequest::new(format!(
                "http://docs.example.org:{port}/"
            )))
            .await
            .unwrap_err();
        assert_eq!(error, FetchError::UnsafeTarget);
        assert_eq!(server.await.unwrap().len(), 1);
    }

    #[tokio::test]
    async fn redirect_to_oversize_url_is_rejected_before_second_request() {
        let location = format!("/{}", "x".repeat(MAX_URL_BYTES));
        let headers = format!("Location: {location}\r\nContent-Length: 0\r\n");
        let (port, server) = local_server(vec![raw_response("302 Found", &headers, b"")]).await;
        let fetcher = test_fetcher(vec![vec![loopback(port)]]);
        let error = fetcher
            .fetch(&FetchRequest::new(format!(
                "http://docs.example.org:{port}/"
            )))
            .await
            .unwrap_err();
        assert_eq!(error, FetchError::InvalidUrl);
        assert_eq!(server.await.unwrap().len(), 1);
    }

    #[tokio::test]
    async fn redirect_re_resolves_and_rejects_rebinding() {
        let (port, server) = local_server(vec![raw_response(
            "302 Found",
            "Location: /next\r\nContent-Length: 0\r\n",
            b"",
        )])
        .await;
        let fetcher = test_fetcher(vec![
            vec![loopback(port)],
            vec![SocketAddr::from(([10, 0, 0, 8], port))],
        ]);
        let error = fetcher
            .fetch(&FetchRequest::new(format!(
                "http://docs.example.org:{port}/"
            )))
            .await
            .unwrap_err();
        assert_eq!(error, FetchError::UnsafeTarget);
        assert_eq!(server.await.unwrap().len(), 1);
    }

    #[tokio::test]
    async fn follows_checked_relative_redirect_and_returns_final_url() {
        let (port, server) = local_server(vec![
            raw_response("302 Found", "Location: /next\r\nContent-Length: 0\r\n", b""),
            raw_response(
                "200 OK",
                "Content-Type: text/plain\r\nContent-Length: 4\r\n",
                b"next",
            ),
        ])
        .await;
        let fetcher = test_fetcher(vec![vec![loopback(port)], vec![loopback(port)]]);
        let result = fetcher
            .fetch(&FetchRequest::new(format!(
                "http://docs.example.org:{port}/start"
            )))
            .await
            .unwrap();
        assert_eq!(result.output, "next");
        assert_eq!(result.url, format!("http://docs.example.org:{port}/next"));
        assert_eq!(server.await.unwrap().len(), 2);
    }

    #[tokio::test]
    async fn rejects_oversize_and_binary_responses() {
        for (headers, body, expected) in [
            (
                "Content-Type: text/plain\r\nContent-Length: 5242881\r\n",
                Vec::new(),
                FetchError::TooLarge,
            ),
            (
                "Content-Type: image/png\r\nContent-Length: 2\r\n",
                vec![0, 1],
                FetchError::UnsupportedMedia,
            ),
            (
                "Content-Type: text/plain; charset=iso-8859-1\r\nContent-Length: 1\r\n",
                vec![0xff],
                FetchError::UnsupportedEncoding,
            ),
            (
                "Content-Type: text/plain\r\nContent-Encoding: gzip\r\nContent-Length: 2\r\n",
                vec![0, 1],
                FetchError::UnsupportedEncoding,
            ),
        ] {
            let (port, server) = local_server(vec![raw_response("200 OK", headers, &body)]).await;
            let fetcher = test_fetcher(vec![vec![loopback(port)]]);
            let error = fetcher
                .fetch(&FetchRequest::new(format!(
                    "http://docs.example.org:{port}/"
                )))
                .await
                .unwrap_err();
            assert_eq!(error, expected);
            server.await.unwrap();
        }
    }

    #[test]
    fn html_text_extraction_is_bounded_and_omits_active_content() {
        let html = "<h1>Title &amp; result</h1><script>do_secret()</script><p>One&nbsp; two &#33;</p><style>ignore</style><div>Done</div>";
        assert_eq!(
            extract_html_text(html).unwrap(),
            "Title & result\nOne two !\nDone"
        );
        assert_eq!(
            extract_html_text("<p>&unknown; &broken</p>").unwrap(),
            "&unknown; &broken"
        );
    }

    #[tokio::test]
    async fn rejects_streamed_body_above_limit_without_content_length() {
        let body = vec![b'x'; MAX_RESPONSE_BYTES + 1];
        let (port, server) = local_server(vec![raw_response(
            "200 OK",
            "Content-Type: text/plain\r\nConnection: close\r\n",
            &body,
        )])
        .await;
        let fetcher = test_fetcher(vec![vec![loopback(port)]]);
        let error = fetcher
            .fetch(&FetchRequest::new(format!(
                "http://docs.example.org:{port}/"
            )))
            .await
            .unwrap_err();
        assert_eq!(error, FetchError::TooLarge);
        server.await.unwrap();
    }

    #[tokio::test]
    async fn pinned_resolver_never_falls_back_on_name_mismatch() {
        let resolver = PinnedResolver {
            host: "docs.example.org.".into(),
            addresses: vec![loopback(8080)],
        };
        let mismatch = dns::Resolve::resolve(&resolver, "docs.example.org".parse().unwrap());
        assert!(mismatch.await.is_err());
        let exact = dns::Resolve::resolve(&resolver, "docs.example.org.".parse().unwrap());
        assert_eq!(
            exact.await.unwrap().collect::<Vec<_>>(),
            vec![loopback(8080)]
        );
    }

    #[tokio::test]
    async fn html_fetch_returns_minimal_text_or_original_markup() {
        let html = b"<h1>A &amp; B</h1><script>secret()</script><p>Done</p>";
        let headers = format!(
            "Content-Type: text/html; charset=utf-8\r\nContent-Length: {}\r\n",
            html.len()
        );
        let (port, server) = local_server(vec![
            raw_response("200 OK", &headers, html),
            raw_response("200 OK", &headers, html),
        ])
        .await;
        let fetcher = test_fetcher(vec![vec![loopback(port)], vec![loopback(port)]]);
        let url = format!("http://docs.example.org:{port}/");
        let text = fetcher.fetch(&FetchRequest::new(&url)).await.unwrap();
        assert_eq!(text.output, "A & B\nDone");
        let html_result = fetcher
            .fetch(&FetchRequest {
                url,
                format: Format::Html,
                timeout: DEFAULT_TIMEOUT,
            })
            .await
            .unwrap();
        assert_eq!(
            html_result.output,
            String::from_utf8(html.to_vec()).unwrap()
        );
        assert_eq!(server.await.unwrap().len(), 2);
    }

    #[tokio::test]
    async fn rejects_oversize_url_and_excessive_dns_answers() {
        let fetcher = test_fetcher(vec![]);
        let url = format!("https://docs.example.org/{}", "x".repeat(MAX_URL_BYTES));
        assert_eq!(
            fetcher.fetch(&FetchRequest::new(url)).await,
            Err(FetchError::InvalidUrl)
        );
        let answers = vec![SocketAddr::from(([8, 8, 8, 8], 80)); MAX_RESOLVED_ADDRESSES + 1];
        let fetcher = test_fetcher(vec![answers]);
        assert_eq!(
            fetcher
                .fetch(&FetchRequest::new("http://docs.example.org/"))
                .await,
            Err(FetchError::UnsafeTarget)
        );
    }

    #[tokio::test]
    async fn rejects_invalid_timeout_without_network() {
        let fetcher = test_fetcher(vec![]);
        for timeout in [Duration::ZERO, Duration::from_secs(121)] {
            let request = FetchRequest {
                url: "https://docs.example.org/".into(),
                format: Format::Markdown,
                timeout,
            };
            assert_eq!(
                fetcher.fetch(&request).await,
                Err(FetchError::InvalidTimeout)
            );
        }
    }
}
