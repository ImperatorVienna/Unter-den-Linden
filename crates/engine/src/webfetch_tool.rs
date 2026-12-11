//! Common chat/work webfetch adapter. The ToolRouter must authorize the exact
//! URL before this synchronous LocalBackend entry point can run.

use linden_protocol::ToolDefinition as ModelToolDefinition;
use linden_tool_api::Cancellation;
use linden_tool_router::{BackendFailure, RegistrationError, ToolRouter, WorkspaceAccess};
use linden_webfetch::{
    FetchError, FetchRequest, FetchResponse, Format, WebFetcher, DEFAULT_TIMEOUT, MAX_TIMEOUT,
    MAX_URL_BYTES,
};
use serde_json::{json, Map, Value};
use std::sync::{
    atomic::{AtomicBool, Ordering},
    Arc,
};
use std::time::Duration;

pub(crate) const NAME: &str = "webfetch";
const MAX_MODEL_OUTPUT_BYTES: usize = 16 * 1024;

trait FetchBackend: Send {
    fn fetch(
        &self,
        request: FetchRequest,
        cancel: &dyn Cancellation,
    ) -> Result<FetchResponse, BackendFailure>;
}

struct SystemFetchBackend;

impl FetchBackend for SystemFetchBackend {
    fn fetch(
        &self,
        request: FetchRequest,
        cancel: &dyn Cancellation,
    ) -> Result<FetchResponse, BackendFailure> {
        if cancel.is_cancelled() {
            return Err(BackendFailure::Cancelled);
        }
        // LocalBackend is synchronous and may be called from inside an async
        // host. A dedicated current-thread runtime avoids nested Tokio
        // block_on panics. Poll cancellation on the caller thread and drop the
        // in-flight request future inside the worker when cancelled.
        let stopped = Arc::new(AtomicBool::new(false));
        std::thread::scope(|scope| {
            let worker_stopped = stopped.clone();
            let worker = scope.spawn(move || {
                let runtime = tokio::runtime::Builder::new_current_thread()
                    .enable_all()
                    .build()
                    .map_err(|_| BackendFailure::Failed)?;
                runtime.block_on(async move {
                    let fetcher = WebFetcher::new();
                    tokio::select! {
                        result = fetcher.fetch(&request) => result.map_err(map_error),
                        () = async {
                            loop {
                                if worker_stopped.load(Ordering::Acquire) {
                                    break;
                                }
                                tokio::time::sleep(Duration::from_millis(50)).await;
                            }
                        } => Err(BackendFailure::Cancelled),
                    }
                })
            });
            while !worker.is_finished() {
                if cancel.is_cancelled() {
                    stopped.store(true, Ordering::Release);
                }
                std::thread::sleep(Duration::from_millis(25));
            }
            worker.join().map_err(|_| BackendFailure::Failed)?
        })
    }
}

fn map_error(error: FetchError) -> BackendFailure {
    match error {
        FetchError::InvalidUrl | FetchError::InvalidTimeout => BackendFailure::InvalidInput,
        FetchError::UnsafeTarget => BackendFailure::Denied,
        FetchError::Timeout => BackendFailure::Reported("webfetch_timeout"),
        FetchError::TooLarge => BackendFailure::Reported("webfetch_too_large"),
        FetchError::UnsupportedMedia
        | FetchError::UnsupportedEncoding
        | FetchError::InvalidUtf8 => BackendFailure::Reported("webfetch_unsupported_content"),
        FetchError::Resolve
        | FetchError::ClientSetup
        | FetchError::Transport
        | FetchError::RedirectLimit
        | FetchError::HttpStatus(_) => BackendFailure::Reported("webfetch_failed"),
    }
}

pub(crate) struct WebFetchTool {
    backend: Box<dyn FetchBackend>,
}

impl WebFetchTool {
    pub(crate) fn new() -> Self {
        Self {
            backend: Box::new(SystemFetchBackend),
        }
    }

    #[cfg(test)]
    fn with_backend(backend: Box<dyn FetchBackend>) -> Self {
        Self { backend }
    }

    pub(crate) fn invoke(
        &self,
        input: &Map<String, Value>,
        cancel: &dyn Cancellation,
    ) -> Result<Value, BackendFailure> {
        let request = parse_request(input)?;
        let requested_url = request.url.clone();
        let response = self.backend.fetch(request, cancel)?;
        let format = match response.format {
            Format::Text => "text",
            Format::Markdown => "markdown",
            Format::Html => "html",
        };
        let output = if response.output.len() > MAX_MODEL_OUTPUT_BYTES {
            let mut end = MAX_MODEL_OUTPUT_BYTES;
            while !response.output.is_char_boundary(end) {
                end -= 1;
            }
            format!(
                "{}\n[Web page truncated: showing the first {end} of {} bytes. Fetch a more specific URL for the remaining content.]",
                &response.output[..end],
                response.output.len()
            )
        } else {
            response.output
        };
        Ok(json!({
            "url": requested_url,
            "contentType": response.content_type,
            "format": format,
            "output": output,
        }))
    }
}

fn parse_request(input: &Map<String, Value>) -> Result<FetchRequest, BackendFailure> {
    if input
        .keys()
        .any(|key| !matches!(key.as_str(), "url" | "format" | "timeout"))
    {
        return Err(BackendFailure::InvalidInput);
    }
    let url = input
        .get("url")
        .and_then(Value::as_str)
        .filter(|url| !url.is_empty() && url.len() <= MAX_URL_BYTES)
        .ok_or(BackendFailure::InvalidInput)?;
    let format = match input.get("format").and_then(Value::as_str) {
        None | Some("markdown") => Format::Markdown,
        Some("text") => Format::Text,
        Some("html") => Format::Html,
        _ => return Err(BackendFailure::InvalidInput),
    };
    let timeout = match input.get("timeout") {
        None => DEFAULT_TIMEOUT,
        Some(value) => {
            let seconds = value.as_f64().ok_or(BackendFailure::InvalidInput)?;
            if !seconds.is_finite() || seconds <= 0.0 || seconds > MAX_TIMEOUT.as_secs_f64() {
                return Err(BackendFailure::InvalidInput);
            }
            Duration::from_secs_f64(seconds)
        }
    };
    Ok(FetchRequest {
        url: url.to_owned(),
        format,
        timeout,
    })
}

pub(crate) fn register_tools<L, M, P>(
    router: &mut ToolRouter<L, M, P>,
) -> Result<(), RegistrationError> {
    router.register_local(
        NAME,
        NAME,
        NAME,
        WorkspaceAccess::InputResource {
            argument: "url".into(),
        },
    )
}

pub(crate) fn model_definition() -> ModelToolDefinition {
    ModelToolDefinition {
        name: NAME.into(),
        description: "Fetch an HTTP or HTTPS URL as markdown (default), text or HTML. Private and local addresses are blocked, responses over 5 MB fail, and only the first 16 KB is returned, so use the most specific URL. timeout is in seconds (default 30, at most 120). Does not run scripts, submit forms or sign in.".into(),
        input_schema: json!({
            "type":"object",
            "properties":{
                "url":{"type":"string","description":"The HTTP or HTTPS URL to fetch content from"},
                "format":{"type":"string","enum":["text","markdown","html"],"description":"Output format; defaults to markdown"},
                "timeout":{"type":"number","exclusiveMinimum":0,"maximum":120,"description":"Optional timeout in seconds"}
            },
            "required":["url"],
            "additionalProperties":false
        }),
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use linden_tool_api::NeverCancel;
    use std::sync::Mutex;

    struct FakeBackend {
        seen: Arc<Mutex<Vec<FetchRequest>>>,
        output: String,
    }

    impl FetchBackend for FakeBackend {
        fn fetch(
            &self,
            request: FetchRequest,
            _cancel: &dyn Cancellation,
        ) -> Result<FetchResponse, BackendFailure> {
            self.seen.lock().unwrap().push(request.clone());
            Ok(FetchResponse {
                url: "https://redirected.example/final".into(),
                content_type: "text/plain; charset=utf-8".into(),
                format: request.format,
                output: self.output.clone(),
            })
        }
    }

    #[test]
    fn old_schema_defaults_and_result_keys_are_preserved() {
        let seen = Arc::new(Mutex::new(Vec::new()));
        let tool = WebFetchTool::with_backend(Box::new(FakeBackend {
            seen: seen.clone(),
            output: "fixture body".into(),
        }));
        let input = json!({"url":"https://public.example/fixture"});
        let result = tool
            .invoke(input.as_object().unwrap(), &NeverCancel)
            .unwrap();
        assert_eq!(
            result,
            json!({
                "url":"https://public.example/fixture",
                "contentType":"text/plain; charset=utf-8",
                "format":"markdown",
                "output":"fixture body"
            })
        );
        assert_eq!(seen.lock().unwrap()[0].timeout, DEFAULT_TIMEOUT);
        assert_eq!(seen.lock().unwrap()[0].format, Format::Markdown);
        let input = json!({"url":"https://public.example/fixture","format":"html","timeout":0.5});
        let result = tool
            .invoke(input.as_object().unwrap(), &NeverCancel)
            .unwrap();
        assert_eq!(result["format"], "html");
        assert_eq!(seen.lock().unwrap()[1].timeout, Duration::from_millis(500));
        for input in [
            json!({}),
            json!({"url":"https://public.example","format":"binary"}),
            json!({"url":"https://public.example","timeout":0}),
            json!({"url":"https://public.example","timeout":121}),
            json!({"url":"https://public.example","extra":"value"}),
        ] {
            assert_eq!(
                tool.invoke(input.as_object().unwrap(), &NeverCancel),
                Err(BackendFailure::InvalidInput)
            );
        }
        assert_eq!(seen.lock().unwrap().len(), 2);
    }

    #[test]
    fn large_page_is_bounded_before_it_becomes_a_tool_result() {
        let tool = WebFetchTool::with_backend(Box::new(FakeBackend {
            seen: Arc::new(Mutex::new(Vec::new())),
            output: "文".repeat(200_000),
        }));
        let input = json!({"url":"https://public.example/reference"});
        let result = tool
            .invoke(input.as_object().unwrap(), &NeverCancel)
            .unwrap();
        let output = result["output"].as_str().unwrap();
        assert!(output.len() < 17_000);
        assert!(output.starts_with('文'));
        assert!(output.contains("[Web page truncated:"));
    }
}
