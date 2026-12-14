//! Cancellable HTTP transport for the three normalized model protocols.
//! Credentials are supplied by the caller; this crate never reads account files.

use linden_protocol::{
    encode_request, Catalog, CodecError, OutputEvent, StreamDecoder, TextProtocol, TurnCollector,
    TurnOutput, TurnRequest,
};
use reqwest::{redirect::Policy, Client, StatusCode};
use std::{fmt, sync::OnceLock, time::Duration};
use tokio_util::sync::CancellationToken;
use url::{Host, Url};

mod provider_failure;
mod retry;
pub use retry::RetryPolicy;

const MAX_CATALOG_BYTES: usize = 4 * 1024 * 1024;
const MAX_PROVIDER_ERROR_BYTES: usize = 16 * 1024;

static PROVIDER_REJECTION_LOG: OnceLock<fn(&str)> = OnceLock::new();

/// Send one line per provider-rejected request (HTTP 400, 413 or 422 that is
/// not a context overflow) to `sink`: status, the provider's error type and
/// its message cut to 300 characters. Unset, nothing is recorded. Provider
/// text is never returned to callers; this is a local diagnostic only, and
/// only the engine binary sets it, to its local log. Later calls are ignored.
pub fn set_provider_rejection_log(sink: fn(&str)) {
    let _ = PROVIDER_REJECTION_LOG.set(sink);
}

/// Why the account's relay refused a request. The device's model service
/// reports these with a typed `relay_*` error code; a provider's own reply is
/// never forwarded with one. Only a full relay is transient.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum RelayRefusal {
    /// The sign-in the relay checks is missing or has expired.
    SignIn,
    /// Relaying is turned off for the account.
    Off,
    /// The provider address is not one the relay forwards to.
    Address,
    /// The account already has as many requests in flight as allowed.
    Busy,
}

#[derive(Clone, Copy, Debug)]
struct RetryHint {
    retry_after: Option<Duration>,
    timeout: bool,
}

fn network_retry_hint(error: &reqwest::Error) -> Option<RetryHint> {
    (error.is_connect() || error.is_timeout() || error.is_body()).then_some(RetryHint {
        retry_after: None,
        timeout: error.is_timeout(),
    })
}

#[derive(Debug)]
pub enum TransportError {
    InvalidOrigin,
    MissingCredential,
    ClientSetup,
    Codec(CodecError),
    InvalidCatalog,
    CatalogTooLarge,
    HttpStatus(StatusCode),
    ProviderQuota,
    /// The account's relay (the gateway or a relay node) refused to forward
    /// the request; see `RelayRefusal`.
    Relay(RelayRefusal),
    /// The provider rejected this input as exceeding its context window
    /// before producing model output. No provider body is retained.
    ContextOverflow,
    Network,
    NetworkTimeout,
    Cancelled,
}

impl fmt::Display for TransportError {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            Self::InvalidOrigin => f.write_str("invalid gateway origin"),
            Self::MissingCredential => f.write_str("missing gateway credential"),
            Self::ClientSetup => f.write_str("cannot initialize model HTTP client"),
            Self::Codec(err) => write!(f, "model codec failed: {err}"),
            Self::InvalidCatalog => f.write_str("model gateway returned an invalid catalog"),
            Self::CatalogTooLarge => f.write_str("model gateway catalog is too large"),
            Self::HttpStatus(status) => write!(f, "model gateway returned HTTP {status}"),
            Self::ProviderQuota => f.write_str("model provider quota exhausted"),
            Self::Relay(refusal) => write!(f, "relay refused the request: {refusal:?}"),
            Self::ContextOverflow => f.write_str("model context window exceeded"),
            Self::Network => f.write_str("model gateway network request failed"),
            Self::NetworkTimeout => f.write_str("model gateway network request timed out"),
            Self::Cancelled => f.write_str("model request cancelled"),
        }
    }
}

impl std::error::Error for TransportError {}

impl From<CodecError> for TransportError {
    fn from(value: CodecError) -> Self {
        Self::Codec(value)
    }
}

/// A single gateway origin and bearer token. Redirects are deliberately
/// disabled so a gateway cannot forward the caller's credential elsewhere.
pub struct GatewayModelClient {
    http: Client,
    origin: Url,
    bearer: String,
    local_route: bool,
    retry_policy: RetryPolicy,
}

impl GatewayModelClient {
    pub fn new(origin: &str, bearer: impl Into<String>) -> Result<Self, TransportError> {
        let origin = Url::parse(origin).map_err(|_| TransportError::InvalidOrigin)?;
        if !matches!(origin.scheme(), "http" | "https")
            || origin.host_str().is_none()
            || !origin.username().is_empty()
            || origin.password().is_some()
            || origin.path() != "/"
            || origin.query().is_some()
            || origin.fragment().is_some()
        {
            return Err(TransportError::InvalidOrigin);
        }
        // Never send a gateway bearer credential in cleartext to a remote host.
        if origin.scheme() == "http" {
            let loopback = match origin.host() {
                Some(Host::Ipv4(address)) => address.is_loopback(),
                Some(Host::Ipv6(address)) => address.is_loopback(),
                Some(Host::Domain(domain)) => domain == "localhost",
                None => false,
            };
            if !loopback {
                return Err(TransportError::InvalidOrigin);
            }
        }
        let bearer = bearer.into();
        if bearer.trim().is_empty() {
            return Err(TransportError::MissingCredential);
        }
        let http = Client::builder()
            .redirect(Policy::none())
            .connect_timeout(Duration::from_secs(15))
            .build()
            .map_err(|_| TransportError::ClientSetup)?;
        Ok(Self {
            http,
            origin,
            bearer,
            local_route: false,
            retry_policy: RetryPolicy::default(),
        })
    }

    /// Select the old desktop host's fixed local-model route. Only a trusted
    /// host configuration may create this client; callers cannot set a path.
    pub fn new_local(origin: &str, bearer: impl Into<String>) -> Result<Self, TransportError> {
        let parsed = Url::parse(origin).map_err(|_| TransportError::InvalidOrigin)?;
        if !matches!(parsed.path(), "/" | "/v1")
            || parsed.query().is_some()
            || parsed.fragment().is_some()
        {
            return Err(TransportError::InvalidOrigin);
        }
        let direct_v1 = parsed.path() == "/v1";
        let mut root = parsed.clone();
        root.set_path("/");
        let mut client = Self::new(root.as_str(), bearer)?;
        let loopback = match client.origin.host() {
            Some(Host::Ipv4(address)) => address.is_loopback(),
            Some(Host::Ipv6(address)) => address.is_loopback(),
            Some(Host::Domain(domain)) => domain == "localhost",
            None => false,
        };
        if client.origin.scheme() != "http" || !loopback {
            return Err(TransportError::InvalidOrigin);
        }
        client.local_route = true;
        // The local service is on this device. A failed connection or model
        // load should surface promptly rather than spend the gateway's
        // exponential retry window on a deterministic local failure.
        client.retry_policy = RetryPolicy::disabled();
        if direct_v1 {
            client.origin.set_path("/v1");
        }
        Ok(client)
    }

    /// Override the bounded model-step retry policy, for example in loopback
    /// tests. Catalog requests and all requests that produced output are not
    /// replayed.
    pub fn with_retry_policy(mut self, policy: RetryPolicy) -> Self {
        self.retry_policy = policy;
        self
    }

    /// Fetch the gateway's complete model catalog. The returned protocol is
    /// authoritative when selecting a model; model IDs are never guessed.
    pub async fn fetch_catalog(
        &self,
        cancel: &CancellationToken,
    ) -> Result<Catalog, TransportError> {
        if cancel.is_cancelled() {
            return Err(TransportError::Cancelled);
        }
        let endpoint = self
            .origin
            .join(if self.local_route && self.origin.path() == "/v1" {
                "/v1/models?category=text_generation"
            } else if self.local_route {
                "/local/v1/models?category=text_generation"
            } else {
                "/v1/models?category=all"
            })
            .map_err(|_| TransportError::InvalidOrigin)?;
        let mut response = tokio::select! {
            _ = cancel.cancelled() => return Err(TransportError::Cancelled),
            result = self.http.get(endpoint).bearer_auth(&self.bearer).send() => {
                result.map_err(|_| TransportError::Network)?
            },
        };
        if !response.status().is_success() {
            return Err(TransportError::HttpStatus(response.status()));
        }
        if response
            .content_length()
            .is_some_and(|length| length > MAX_CATALOG_BYTES as u64)
        {
            return Err(TransportError::CatalogTooLarge);
        }
        let mut bytes = Vec::new();
        loop {
            let chunk = tokio::select! {
                _ = cancel.cancelled() => return Err(TransportError::Cancelled),
                result = response.chunk() => result.map_err(|_| TransportError::Network)?,
            };
            let Some(chunk) = chunk else { break };
            if bytes.len().saturating_add(chunk.len()) > MAX_CATALOG_BYTES {
                return Err(TransportError::CatalogTooLarge);
            }
            bytes.extend_from_slice(&chunk);
        }
        if self.local_route {
            let mut value: serde_json::Value =
                serde_json::from_slice(&bytes).map_err(|_| TransportError::InvalidCatalog)?;
            let entries = value
                .get_mut("data")
                .and_then(serde_json::Value::as_array_mut)
                .ok_or(TransportError::InvalidCatalog)?;
            if entries.iter().any(|entry| {
                entry.get("category").and_then(serde_json::Value::as_str) != Some("text_generation")
                    || entry.get("provider").and_then(serde_json::Value::as_str) != Some("local")
                    || entry.get("protocol").and_then(serde_json::Value::as_str)
                        != Some("chat_completions")
                    || !entry
                        .get("component_ready")
                        .is_some_and(serde_json::Value::is_boolean)
            }) {
                return Err(TransportError::InvalidCatalog);
            }
            entries.retain(|entry| entry["component_ready"] == true);
            return Catalog::from_gateway_json(
                &serde_json::to_vec(&value).map_err(|_| TransportError::InvalidCatalog)?,
            )
            .map_err(|_| TransportError::InvalidCatalog);
        }
        Catalog::from_gateway_json(&bytes).map_err(|_| TransportError::InvalidCatalog)
    }

    /// Stream and normalize a single model turn. Only an attempt that emitted
    /// no event can be replayed after a transient failure; completed output
    /// and tool calls are never duplicated. Backoff is cancellation-aware.
    pub async fn stream_step(
        &self,
        protocol: TextProtocol,
        request: &TurnRequest,
        cancel: &CancellationToken,
        mut on_event: impl FnMut(OutputEvent),
    ) -> Result<TurnOutput, TransportError> {
        let mut retries = 0_u8;
        let mut timeouts = 0_u8;
        loop {
            let mut hint = None;
            let mut emitted = false;
            let result = self
                .stream_step_once(protocol, request, cancel, &mut hint, |event| {
                    emitted = true;
                    on_event(event);
                })
                .await;
            let error = match result {
                Ok(output) => return Ok(output),
                Err(error) => error,
            };
            if emitted
                || !matches!(
                    error,
                    TransportError::HttpStatus(_)
                        | TransportError::Relay(RelayRefusal::Busy)
                        | TransportError::Network
                        | TransportError::NetworkTimeout
                )
            {
                return Err(error);
            }
            let Some(hint) = hint else {
                return Err(error);
            };
            if hint.timeout {
                timeouts = timeouts.saturating_add(1);
            }
            if !self.retry_policy.should_retry(retries, timeouts) {
                return Err(error);
            }
            let delay = self.retry_policy.delay(retries, hint.retry_after);
            retries += 1;
            tokio::select! {
                _ = cancel.cancelled() => return Err(TransportError::Cancelled),
                _ = tokio::time::sleep(delay) => {},
            }
        }
    }

    async fn stream_step_once(
        &self,
        protocol: TextProtocol,
        request: &TurnRequest,
        cancel: &CancellationToken,
        retry_hint: &mut Option<RetryHint>,
        mut on_event: impl FnMut(OutputEvent),
    ) -> Result<TurnOutput, TransportError> {
        if cancel.is_cancelled() {
            return Err(TransportError::Cancelled);
        }
        let encoded = encode_request(protocol, request)?;
        let endpoint = self
            .origin
            .join(if self.local_route && self.origin.path() == "/v1" {
                "/v1/chat/completions"
            } else if self.local_route {
                "/local/v1/chat/completions"
            } else {
                encoded.path
            })
            .map_err(|_| TransportError::InvalidOrigin)?;
        let mut outgoing = self
            .http
            .post(endpoint)
            .header(reqwest::header::ACCEPT, "text/event-stream")
            .json(&encoded.body);
        // This client talks to the Linden gateway, which authenticates every
        // protocol with the same bearer token. The gateway supplies the
        // provider's API key when it forwards a Messages request.
        outgoing = outgoing.bearer_auth(&self.bearer);
        if protocol == TextProtocol::Messages {
            outgoing = outgoing.header("anthropic-version", "2023-06-01");
        }
        if !encoded.betas.is_empty() {
            outgoing = outgoing.header("anthropic-beta", encoded.betas.join(","));
        }
        let send = outgoing.send();
        let mut response = tokio::select! {
            _ = cancel.cancelled() => return Err(TransportError::Cancelled),
            result = send => match result {
                Ok(response) => response,
                Err(error) => {
                    *retry_hint = network_retry_hint(&error);
                    return Err(if error.is_timeout() {
                        TransportError::NetworkTimeout
                    } else {
                        TransportError::Network
                    });
                }
            },
        };
        if !response.status().is_success() {
            let status = response.status();
            if (status == StatusCode::TOO_MANY_REQUESTS || status.is_server_error())
                && response
                    .headers()
                    .get("x-should-retry")
                    .and_then(|value| value.to_str().ok())
                    != Some("false")
            {
                *retry_hint = Some(RetryHint {
                    retry_after: retry::retry_after(response.headers()),
                    timeout: false,
                });
            }
            if matches!(
                status,
                StatusCode::BAD_REQUEST
                    | StatusCode::UNAUTHORIZED
                    | StatusCode::PAYMENT_REQUIRED
                    | StatusCode::FORBIDDEN
                    | StatusCode::PAYLOAD_TOO_LARGE
                    | StatusCode::UNPROCESSABLE_ENTITY
                    | StatusCode::TOO_MANY_REQUESTS
            ) {
                let mut body = Vec::new();
                let mut complete = true;
                loop {
                    let chunk = tokio::select! {
                        _ = cancel.cancelled() => return Err(TransportError::Cancelled),
                        result = response.chunk() => match result {
                            Ok(chunk) => chunk,
                            Err(error) => {
                                if retry_hint.is_none() {
                                    *retry_hint = network_retry_hint(&error);
                                }
                                return Err(if error.is_timeout() {
                                    TransportError::NetworkTimeout
                                } else {
                                    TransportError::Network
                                });
                            }
                        },
                    };
                    let Some(chunk) = chunk else { break };
                    if body.len().saturating_add(chunk.len()) > MAX_PROVIDER_ERROR_BYTES {
                        // An oversized 429 body might hide a quota code. Do
                        // not replay an error that we could not classify.
                        *retry_hint = None;
                        complete = false;
                        break;
                    }
                    body.extend_from_slice(&chunk);
                }
                // Only a structured provider code distinguishes exhausted
                // quota from an ordinary 429 rate limit. Never return
                // provider response text, which may contain sensitive data;
                // a rejected request's type and short message go only to the
                // local diagnostic log, when one is set.
                if let Ok(value) = serde_json::from_slice::<serde_json::Value>(&body) {
                    if let Some(refusal) = provider_failure::relay_refusal(&value) {
                        return Err(TransportError::Relay(refusal));
                    }
                    if matches!(
                        status,
                        StatusCode::TOO_MANY_REQUESTS | StatusCode::PAYMENT_REQUIRED
                    ) && ["/error/code", "/error/type"].iter().any(|path| {
                        value.pointer(path).and_then(|code| code.as_str())
                            == Some("insufficient_quota")
                    }) {
                        return Err(TransportError::ProviderQuota);
                    }
                    if matches!(
                        status,
                        StatusCode::BAD_REQUEST
                            | StatusCode::PAYLOAD_TOO_LARGE
                            | StatusCode::UNPROCESSABLE_ENTITY
                    ) && provider_failure::is_context_overflow(&value)
                    {
                        return Err(TransportError::ContextOverflow);
                    }
                }
                if matches!(
                    status,
                    StatusCode::BAD_REQUEST
                        | StatusCode::PAYLOAD_TOO_LARGE
                        | StatusCode::UNPROCESSABLE_ENTITY
                ) {
                    if let Some(sink) = PROVIDER_REJECTION_LOG.get() {
                        sink(&provider_failure::rejection_line(
                            status.as_u16(),
                            &body,
                            complete,
                        ));
                    }
                }
            }
            return Err(TransportError::HttpStatus(status));
        }
        let mut decoder = StreamDecoder::new(protocol);
        let mut collector = TurnCollector::default();
        let mut output_started = false;
        let mut error_prefix = Vec::new();
        let mut error_prefix_complete = true;
        loop {
            let chunk = tokio::select! {
                _ = cancel.cancelled() => return Err(TransportError::Cancelled),
                result = response.chunk() => match result {
                    Ok(chunk) => chunk,
                    Err(error) => {
                        *retry_hint = network_retry_hint(&error);
                        return Err(if error.is_timeout() {
                            TransportError::NetworkTimeout
                        } else {
                            TransportError::Network
                        });
                    }
                },
            };
            let Some(chunk) = chunk else { break };
            if error_prefix_complete {
                if error_prefix.len().saturating_add(chunk.len()) <= MAX_PROVIDER_ERROR_BYTES {
                    error_prefix.extend_from_slice(&chunk);
                } else {
                    error_prefix.clear();
                    error_prefix_complete = false;
                }
            }
            publish_events(
                decoder.push_chunk(&chunk)?,
                &mut collector,
                &mut on_event,
                &mut output_started,
                &error_prefix,
            )?;
        }
        publish_events(
            decoder.finish()?,
            &mut collector,
            &mut on_event,
            &mut output_started,
            &error_prefix,
        )?;
        Ok(collector.into_output())
    }
}

fn publish_events(
    events: Vec<OutputEvent>,
    collector: &mut TurnCollector,
    on_event: &mut impl FnMut(OutputEvent),
    output_started: &mut bool,
    error_prefix: &[u8],
) -> Result<(), TransportError> {
    for event in events {
        if matches!(event, OutputEvent::ProviderError { .. })
            && !*output_started
            && provider_failure::stream_provider_quota(error_prefix)
        {
            // A typed quota failure is final. Do not publish provider text
            // or retry the request as though it were transient throttling.
            return Err(TransportError::ProviderQuota);
        }
        if matches!(event, OutputEvent::ProviderError { .. })
            && !*output_started
            && provider_failure::stream_context_overflow(error_prefix)
        {
            // No visible model output or terminal failure is published for a
            // step that the caller may recover through compaction.
            return Err(TransportError::ContextOverflow);
        }
        if matches!(
            event,
            OutputEvent::TextStart { .. }
                | OutputEvent::TextDelta { .. }
                | OutputEvent::TextEnd { .. }
                | OutputEvent::ReasoningStart { .. }
                | OutputEvent::ReasoningDelta { .. }
                | OutputEvent::ReasoningEnd { .. }
                | OutputEvent::RedactedThinking { .. }
                | OutputEvent::ToolInputStart { .. }
                | OutputEvent::ToolInputDelta { .. }
                | OutputEvent::ToolInputEnd { .. }
                | OutputEvent::ToolCall { .. }
                | OutputEvent::ProviderActivity
                | OutputEvent::ProviderBlock { .. }
        ) {
            *output_started = true;
        }
        collector.push(event.clone());
        on_event(event);
    }
    Ok(())
}
