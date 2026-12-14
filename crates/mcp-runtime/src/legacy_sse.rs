//! The 2024-11-05 two-endpoint HTTP+SSE transport.
//!
//! rmcp 3.10.0 removed its old SSE transport (see its `transport/common.rs`),
//! so this small adapter implements its public `Transport<RoleClient>` trait.
//! GET opens the event stream and receives an `endpoint` event; JSON-RPC is
//! POSTed to that same-origin endpoint, while replies arrive as `message`
//! events on the original stream. URLs, headers and message bodies are never
//! included in errors or logs.

use std::{collections::BTreeMap, future::Future};

use http::{
    header::{ACCEPT, CONTENT_TYPE, WWW_AUTHENTICATE},
    HeaderMap, HeaderName, HeaderValue, StatusCode,
};
use reqwest::{redirect::Policy, Client, Response};
use rmcp::{
    service::{RoleClient, RxJsonRpcMessage, TxJsonRpcMessage},
    transport::Transport,
};
use thiserror::Error;
use tokio_util::sync::CancellationToken;
use url::Url;

use crate::{ConnectFailure, RuntimeError};

const MAX_EVENT_BYTES: usize = 16 * 1024 * 1024;
const MAX_ENDPOINT_BYTES: usize = 4_096;
const MAX_EVENT_NAME_BYTES: usize = 128;

#[derive(Debug, Error)]
pub(crate) enum LegacySseError {
    #[error("legacy MCP SSE connection closed")]
    Closed,
    #[error("legacy MCP SSE request failed")]
    SendFailed,
    #[error("legacy MCP SSE event was invalid")]
    InvalidEvent,
}

pub(crate) struct LegacySseTransport {
    client: Client,
    endpoint: Url,
    headers: HeaderMap,
    stream: Option<SseReader>,
    shutdown: CancellationToken,
    disconnected: CancellationToken,
}

impl LegacySseTransport {
    pub(crate) async fn open(
        url: &str,
        headers: &BTreeMap<String, String>,
    ) -> Result<Self, ConnectFailure> {
        let sse_url = Url::parse(url).map_err(|_| RuntimeError::InvalidConfig)?;
        let mut parsed_headers = HeaderMap::new();
        for (key, value) in headers {
            let key =
                HeaderName::from_bytes(key.as_bytes()).map_err(|_| RuntimeError::InvalidConfig)?;
            let value = HeaderValue::from_str(value).map_err(|_| RuntimeError::InvalidConfig)?;
            parsed_headers.insert(key, value);
        }
        // A redirect could forward configured Authorization headers to an
        // unrelated origin. Legacy endpoint discovery is restricted likewise.
        let client = Client::builder()
            .redirect(Policy::none())
            .build()
            .map_err(|_| RuntimeError::ConnectionFailed)?;
        let response = client
            .get(sse_url.clone())
            .headers(parsed_headers.clone())
            .header(ACCEPT, "text/event-stream")
            .send()
            .await
            .map_err(|_| RuntimeError::ConnectionFailed)?;
        if matches!(
            response.status(),
            StatusCode::UNAUTHORIZED | StatusCode::FORBIDDEN
        ) {
            let challenge = response
                .headers()
                .get(WWW_AUTHENTICATE)
                .and_then(|value| value.to_str().ok())
                .filter(|value| value.len() <= 8_192)
                .map(str::to_owned);
            return Err(ConnectFailure {
                error: RuntimeError::AuthorizationRequired,
                challenge,
            });
        }
        if !response.status().is_success() || !is_event_stream(response.headers()) {
            return Err(RuntimeError::ConnectionFailed.into());
        }
        let mut reader = SseReader::new(response);
        let endpoint = loop {
            match reader.next_event().await {
                Ok(Some(event)) if event.name == "endpoint" => {
                    break resolve_endpoint(&sse_url, &event.data)
                        .ok_or(RuntimeError::ConnectionFailed)?;
                }
                Ok(Some(_)) => continue,
                Ok(None) | Err(_) => return Err(RuntimeError::ConnectionFailed.into()),
            }
        };
        Ok(Self {
            client,
            endpoint,
            headers: parsed_headers,
            stream: Some(reader),
            shutdown: CancellationToken::new(),
            disconnected: CancellationToken::new(),
        })
    }

    pub(crate) fn disconnected(&self) -> CancellationToken {
        self.disconnected.clone()
    }
}

impl Transport<RoleClient> for LegacySseTransport {
    type Error = LegacySseError;

    fn send(
        &mut self,
        item: TxJsonRpcMessage<RoleClient>,
    ) -> impl Future<Output = Result<(), Self::Error>> + Send + 'static {
        let client = self.client.clone();
        let endpoint = self.endpoint.clone();
        let mut headers = self.headers.clone();
        let shutdown = self.shutdown.clone();
        let disconnected = self.disconnected.clone();
        async move {
            if shutdown.is_cancelled() {
                return Err(LegacySseError::Closed);
            }
            let body = serde_json::to_vec(&item).map_err(|_| LegacySseError::SendFailed)?;
            headers.remove(CONTENT_TYPE);
            let outcome = tokio::select! {
                biased;
                _ = shutdown.cancelled() => return Err(LegacySseError::Closed),
                result = client.post(endpoint)
                    .headers(headers)
                    .header(CONTENT_TYPE, "application/json")
                    .body(body)
                    .send() => result,
            };
            match outcome {
                Ok(response) if response.status().is_success() => Ok(()),
                _ => {
                    disconnected.cancel();
                    Err(LegacySseError::SendFailed)
                }
            }
        }
    }

    async fn receive(&mut self) -> Option<RxJsonRpcMessage<RoleClient>> {
        let reader = self.stream.as_mut()?;
        loop {
            let event = tokio::select! {
                biased;
                _ = self.shutdown.cancelled() => return None,
                event = reader.next_event() => event,
            };
            match event {
                Ok(Some(event)) if event.name == "message" => {
                    match serde_json::from_str::<RxJsonRpcMessage<RoleClient>>(&event.data) {
                        Ok(message) => return Some(message),
                        Err(_) => {
                            self.stream = None;
                            self.disconnected.cancel();
                            return None;
                        }
                    }
                }
                Ok(Some(_)) => continue,
                Ok(None) | Err(_) => {
                    self.stream = None;
                    self.disconnected.cancel();
                    return None;
                }
            }
        }
    }

    async fn close(&mut self) -> Result<(), Self::Error> {
        self.shutdown.cancel();
        self.disconnected.cancel();
        self.stream = None;
        Ok(())
    }
}

fn is_event_stream(headers: &HeaderMap) -> bool {
    headers
        .get(CONTENT_TYPE)
        .and_then(|value| value.to_str().ok())
        .and_then(|value| value.split(';').next())
        .is_some_and(|value| value.trim().eq_ignore_ascii_case("text/event-stream"))
}

fn resolve_endpoint(base: &Url, data: &str) -> Option<Url> {
    if data.is_empty() || data.len() > MAX_ENDPOINT_BYTES || data.trim() != data {
        return None;
    }
    let endpoint = base.join(data).ok()?;
    if endpoint.origin() != base.origin()
        || !matches!(endpoint.scheme(), "http" | "https")
        || !endpoint.username().is_empty()
        || endpoint.password().is_some()
        || endpoint.fragment().is_some()
    {
        return None;
    }
    Some(endpoint)
}

struct SseEvent {
    name: String,
    data: String,
}

struct SseReader {
    response: Response,
    chunk: Vec<u8>,
    offset: usize,
    line: Vec<u8>,
    event_name: String,
    event_data: Vec<u8>,
}

impl SseReader {
    fn new(response: Response) -> Self {
        Self {
            response,
            chunk: Vec::new(),
            offset: 0,
            line: Vec::new(),
            event_name: String::new(),
            event_data: Vec::new(),
        }
    }

    async fn next_event(&mut self) -> Result<Option<SseEvent>, LegacySseError> {
        loop {
            if self.offset < self.chunk.len() {
                let byte = self.chunk[self.offset];
                self.offset += 1;
                if byte == b'\n' {
                    if let Some(event) = self.finish_line()? {
                        return Ok(Some(event));
                    }
                } else {
                    self.line.push(byte);
                    if self.line.len().saturating_add(self.event_data.len()) > MAX_EVENT_BYTES {
                        return Err(LegacySseError::InvalidEvent);
                    }
                }
                continue;
            }
            let next = self
                .response
                .chunk()
                .await
                .map_err(|_| LegacySseError::Closed)?;
            let Some(next) = next else {
                return Ok(None);
            };
            if next.len() > MAX_EVENT_BYTES {
                return Err(LegacySseError::InvalidEvent);
            }
            self.chunk = next.to_vec();
            self.offset = 0;
        }
    }

    fn finish_line(&mut self) -> Result<Option<SseEvent>, LegacySseError> {
        if self.line.last() == Some(&b'\r') {
            self.line.pop();
        }
        if self.line.is_empty() {
            let name = std::mem::take(&mut self.event_name);
            let mut data = std::mem::take(&mut self.event_data);
            if data.is_empty() {
                return Ok(None);
            }
            if data.last() == Some(&b'\n') {
                data.pop();
            }
            let data = String::from_utf8(data).map_err(|_| LegacySseError::InvalidEvent)?;
            return Ok(Some(SseEvent {
                name: if name.is_empty() {
                    "message".into()
                } else {
                    name
                },
                data,
            }));
        }
        let line = std::mem::take(&mut self.line);
        if line[0] == b':' {
            return Ok(None);
        }
        let (field, value) = match line.iter().position(|byte| *byte == b':') {
            Some(index) => (&line[..index], &line[index + 1..]),
            None => (line.as_slice(), &[][..]),
        };
        let value = value.strip_prefix(b" ").unwrap_or(value);
        match field {
            b"event" => {
                if value.len() > MAX_EVENT_NAME_BYTES {
                    return Err(LegacySseError::InvalidEvent);
                }
                self.event_name =
                    String::from_utf8(value.to_vec()).map_err(|_| LegacySseError::InvalidEvent)?;
            }
            b"data" => {
                self.event_data.extend_from_slice(value);
                self.event_data.push(b'\n');
                if self.event_data.len() > MAX_EVENT_BYTES {
                    return Err(LegacySseError::InvalidEvent);
                }
            }
            _ => {}
        }
        Ok(None)
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn endpoint_must_stay_on_original_origin() {
        let base = Url::parse("https://example.test/sse").unwrap();
        assert_eq!(
            resolve_endpoint(&base, "/messages?session=1")
                .unwrap()
                .as_str(),
            "https://example.test/messages?session=1"
        );
        assert!(resolve_endpoint(&base, "https://elsewhere.test/messages").is_none());
        assert!(resolve_endpoint(&base, "//elsewhere.test/messages").is_none());
        assert!(resolve_endpoint(&base, "http://example.test/messages").is_none());
        assert!(resolve_endpoint(&base, "/messages#fragment").is_none());
        assert!(resolve_endpoint(&base, " /messages").is_none());
    }
}
