//! Independent document task manager and parsers. The PDF OCR adapter invokes
//! the installed platform component only for pages without a text layer.
//! File permission and path resolution remain the host's responsibility.

#[cfg(feature = "pdf")]
mod ocr_backend;
#[cfg(feature = "office")]
mod office_backend;
#[cfg(feature = "pdf")]
mod pdf_backend;

#[cfg(feature = "office")]
pub use office_backend::OfficeError;
/// Office creation, editing and legacy conversion on bytes, shared by the
/// host byte interface and the model's document tools. Callers own path
/// authorization and saving.
#[cfg(feature = "office")]
pub mod office {
    pub use crate::office_backend::{
        convert_legacy, create, edit, Cell, Edit, Format, OfficeError, Result,
    };
}

#[cfg(feature = "office")]
pub fn office_call(method: &str, input: Value) -> std::result::Result<Value, OfficeError> {
    office_backend::call(method, input)
}

use base64::Engine;
use serde::{Deserialize, Serialize};
use serde_json::{json, Value};
use std::collections::HashMap;
use std::fmt;
use std::sync::atomic::{AtomicBool, AtomicU64, Ordering};
use std::sync::{Arc, Condvar, Mutex, MutexGuard, OnceLock, Weak};
use std::thread;
use std::time::{Duration, Instant};

pub const FILE_LIMIT: usize = 50_000_000;
pub const TEXT_LIMIT: usize = 400_000;
pub const CHUNK_LIMIT: usize = 1_000_000;
pub const MAX_ACTIVE: usize = 4;
pub const UPLOAD_TIMEOUT: Duration = Duration::from_secs(180);
const RPC_CHUNK_BASE64_LIMIT: usize = 1_333_336;
const DIRECT_BASE64_LIMIT: usize = FILE_LIMIT.div_ceil(3) * 4;
static NEXT_MANAGER_ID: AtomicU64 = AtomicU64::new(1);
static EXPIRY_REAPER: OnceLock<Option<Arc<ExpiryReaper>>> = OnceLock::new();

#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub struct DocumentError {
    code: &'static str,
}

impl DocumentError {
    const fn new(code: &'static str) -> Self {
        Self { code }
    }
    pub const fn code(self) -> &'static str {
        self.code
    }
}

impl fmt::Display for DocumentError {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str(self.code)
    }
}
impl std::error::Error for DocumentError {}

pub type Result<T> = std::result::Result<T, DocumentError>;

#[derive(Clone, Copy, Debug, Deserialize, Serialize)]
#[serde(deny_unknown_fields)]
pub struct Inspection {
    pub pages: bool,
}

#[derive(Clone, Debug, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct OpenInput {
    pub id: String,
    pub name: String,
    pub inspection: Option<Inspection>,
    pub language: Option<String>,
    #[serde(default)]
    pub ocr: bool,
}

#[derive(Clone, Debug, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct AppendInput {
    pub id: String,
    pub base64: String,
}

#[derive(Clone, Debug, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct ParseInput {
    pub id: String,
    pub name: String,
    pub base64: String,
    pub inspection: Option<Inspection>,
    pub language: Option<String>,
    #[serde(default)]
    pub ocr: bool,
}

#[derive(Clone, Debug, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct TaskInput {
    pub id: String,
}

#[derive(Clone, Debug, PartialEq, Serialize)]
pub struct DocumentResult {
    pub text: String,
    pub warnings: Vec<String>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub pages: Option<u32>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub inspected: Option<bool>,
}

#[derive(Clone, Copy, Debug, Eq, PartialEq, Serialize)]
pub struct DocumentStatus {
    pub active: bool,
    pub page: u32,
    pub total: u32,
}

struct Upload {
    name: String,
    inspection: Option<Inspection>,
    language: Option<String>,
    ocr: bool,
    data: Vec<u8>,
    expires_at: Instant,
}

struct DocumentPayload {
    name: String,
    data: Vec<u8>,
    inspection: Option<Inspection>,
    language: Option<String>,
    ocr: bool,
}

struct Active {
    cancelled: Arc<AtomicBool>,
    page: u32,
    total: u32,
    generation: u64,
}

#[derive(Default)]
struct Inner {
    uploads: HashMap<String, Upload>,
    active: HashMap<String, Active>,
    generation: u64,
    closed: bool,
}

#[derive(Default)]
struct ExpiryReaper {
    state: Mutex<ExpiryState>,
    wake: Condvar,
}

#[derive(Default)]
struct ExpiryState {
    managers: HashMap<u64, Weak<Mutex<Inner>>>,
    revision: u64,
}

impl ExpiryReaper {
    fn register(&self, id: u64, inner: &Arc<Mutex<Inner>>) {
        let mut state = self
            .state
            .lock()
            .unwrap_or_else(|poisoned| poisoned.into_inner());
        state.managers.insert(id, Arc::downgrade(inner));
        state.revision = state.revision.wrapping_add(1);
        self.wake.notify_one();
    }

    fn unregister(&self, id: u64) {
        let mut state = self
            .state
            .lock()
            .unwrap_or_else(|poisoned| poisoned.into_inner());
        if state.managers.remove(&id).is_some() {
            state.revision = state.revision.wrapping_add(1);
            self.wake.notify_one();
        }
    }
}

fn expiry_reaper() -> Option<&'static Arc<ExpiryReaper>> {
    EXPIRY_REAPER
        .get_or_init(|| {
            let reaper = Arc::new(ExpiryReaper::default());
            let worker = Arc::clone(&reaper);
            thread::Builder::new()
                .name("linden-document-expiry".into())
                .spawn(move || expire_uploads(worker))
                .ok()
                .map(|_| reaper)
        })
        .as_ref()
}

fn expire_uploads(reaper: Arc<ExpiryReaper>) {
    loop {
        let (managers, revision) = {
            let mut state = reaper
                .state
                .lock()
                .unwrap_or_else(|poisoned| poisoned.into_inner());
            while state.managers.is_empty() {
                state = reaper
                    .wake
                    .wait(state)
                    .unwrap_or_else(|poisoned| poisoned.into_inner());
            }
            (
                state
                    .managers
                    .iter()
                    .map(|(id, inner)| (*id, Weak::clone(inner)))
                    .collect::<Vec<_>>(),
                state.revision,
            )
        };
        let mut next_deadline: Option<Instant> = None;
        for (id, weak_inner) in managers {
            if let Some(inner) = weak_inner.upgrade() {
                let mut inner = inner
                    .lock()
                    .unwrap_or_else(|poisoned| poisoned.into_inner());
                let now = Instant::now();
                inner.uploads.retain(|_, upload| upload.expires_at > now);
                if let Some(deadline) = inner.uploads.values().map(|upload| upload.expires_at).min()
                {
                    next_deadline = Some(next_deadline.map_or(deadline, |next| next.min(deadline)));
                } else {
                    // Keep the same lock order as open/cancel: manager before registry.
                    reaper.unregister(id);
                }
            } else {
                reaper.unregister(id);
            }
        }
        let state = reaper
            .state
            .lock()
            .unwrap_or_else(|poisoned| poisoned.into_inner());
        // An upload may have been opened while we scanned. In that case rescan
        // instead of sleeping on a stale deadline or losing its notification.
        if state.revision != revision {
            continue;
        }
        if let Some(deadline) = next_deadline {
            let _unused = reaper
                .wake
                .wait_timeout(state, deadline.saturating_duration_since(Instant::now()))
                .unwrap_or_else(|poisoned| poisoned.into_inner());
        }
    }
}

#[derive(Clone)]
pub struct DocumentTasks {
    inner: Arc<Mutex<Inner>>,
    timeout: Duration,
    id: u64,
}

impl Drop for DocumentTasks {
    fn drop(&mut self) {
        if Arc::strong_count(&self.inner) == 1 {
            self.unregister_expiry();
        }
    }
}

impl Default for DocumentTasks {
    fn default() -> Self {
        Self::new()
    }
}

impl DocumentTasks {
    pub fn new() -> Self {
        Self {
            inner: Arc::new(Mutex::new(Inner::default())),
            timeout: UPLOAD_TIMEOUT,
            id: NEXT_MANAGER_ID.fetch_add(1, Ordering::Relaxed),
        }
    }

    /// Exposed for deterministic timeout tests; production uses 180 seconds.
    pub fn with_timeout(timeout: Duration) -> Self {
        Self {
            inner: Arc::new(Mutex::new(Inner::default())),
            timeout,
            id: NEXT_MANAGER_ID.fetch_add(1, Ordering::Relaxed),
        }
    }

    fn unregister_expiry(&self) {
        if let Some(Some(reaper)) = EXPIRY_REAPER.get() {
            reaper.unregister(self.id);
        }
    }

    fn lock(&self) -> MutexGuard<'_, Inner> {
        let mut inner = self
            .inner
            .lock()
            .unwrap_or_else(|poisoned| poisoned.into_inner());
        let now = Instant::now();
        let had_uploads = !inner.uploads.is_empty();
        inner.uploads.retain(|_, upload| upload.expires_at > now);
        if had_uploads && inner.uploads.is_empty() {
            self.unregister_expiry();
        }
        inner
    }

    pub fn open(&self, input: OpenInput) -> Result<bool> {
        validate_id_name(&input.id, &input.name)?;
        let mut inner = self.lock();
        if inner.closed {
            return Err(DocumentError::new("cancelled"));
        }
        if inner.uploads.contains_key(&input.id) || inner.active.contains_key(&input.id) {
            return Err(DocumentError::new("duplicate-task"));
        }
        if inner.uploads.len() + inner.active.len() >= MAX_ACTIVE {
            return Err(DocumentError::new("busy"));
        }
        let reaper = expiry_reaper().ok_or(DocumentError::new("busy"))?;
        let expires_at = Instant::now()
            .checked_add(self.timeout)
            .ok_or(DocumentError::new("invalid-request"))?;
        inner.uploads.insert(
            input.id,
            Upload {
                name: input.name,
                inspection: input.inspection,
                language: input.language,
                ocr: input.ocr,
                data: Vec::new(),
                expires_at,
            },
        );
        reaper.register(self.id, &self.inner);
        Ok(true)
    }

    pub fn append(&self, input: AppendInput) -> Result<bool> {
        if input.base64.len() > RPC_CHUNK_BASE64_LIMIT {
            return Err(DocumentError::new("invalid-request"));
        }
        let mut inner = self.lock();
        let upload = inner
            .uploads
            .get(&input.id)
            .ok_or(DocumentError::new("cancelled"))?;
        // Canonical base64 is required, including padding. Decode only after the
        // bounded input check to avoid allocating attacker-sized chunks.
        let data = decode_canonical(&input.base64)?;
        if data.len() > CHUNK_LIMIT {
            return Err(DocumentError::new("encoding"));
        }
        if !fits_file_limit(upload.data.len(), data.len()) {
            inner.uploads.remove(&input.id);
            if inner.uploads.is_empty() {
                self.unregister_expiry();
            }
            return Err(DocumentError::new("size"));
        }
        if let Some(upload) = inner.uploads.get_mut(&input.id) {
            upload.data.extend(data);
        }
        Ok(true)
    }

    /// Transfers an upload into an active parse. The returned guard owns its
    /// bytes and clears active state on drop, even when decoding fails.
    pub fn begin_run(&self, id: &str) -> Result<RunningTask> {
        let mut inner = self.lock();
        let upload = inner
            .uploads
            .remove(id)
            .ok_or(DocumentError::new("cancelled"))?;
        if inner.uploads.is_empty() {
            self.unregister_expiry();
        }
        if inner.active.contains_key(id) {
            return Err(DocumentError::new("duplicate-task"));
        }
        Ok(start_task(
            &mut inner,
            self.inner.clone(),
            id.to_owned(),
            DocumentPayload {
                name: upload.name,
                data: upload.data,
                inspection: upload.inspection,
                language: upload.language,
                ocr: upload.ocr,
            },
        ))
    }

    pub fn run(&self, id: &str) -> Result<DocumentResult> {
        self.begin_run(id)?.finish()
    }

    pub fn begin_parse(&self, input: ParseInput) -> Result<RunningTask> {
        validate_id_name(&input.id, &input.name)?;
        let mut inner = self.lock();
        if inner.closed {
            return Err(DocumentError::new("cancelled"));
        }
        if inner.active.contains_key(&input.id) {
            return Err(DocumentError::new("duplicate-task"));
        }
        if inner.active.len() >= MAX_ACTIVE {
            return Err(DocumentError::new("busy"));
        }
        if input.base64.len() > DIRECT_BASE64_LIMIT {
            return Err(DocumentError::new("size"));
        }
        let data = decode_canonical(&input.base64)?;
        if data.len() >= FILE_LIMIT {
            return Err(DocumentError::new("size"));
        }
        Ok(start_task(
            &mut inner,
            self.inner.clone(),
            input.id,
            DocumentPayload {
                name: input.name,
                data,
                inspection: input.inspection,
                language: input.language,
                ocr: input.ocr,
            },
        ))
    }

    /// Parse bytes already read through a host-authorized file handle without
    /// allocating a second, base64-encoded copy. The host remains responsible
    /// for path grants and for checking its cancellation source while running.
    pub fn begin_parse_bytes(
        &self,
        id: String,
        name: String,
        data: Vec<u8>,
        inspection: Option<Inspection>,
        language: Option<String>,
        ocr: bool,
    ) -> Result<RunningTask> {
        validate_id_name(&id, &name)?;
        let mut inner = self.lock();
        if inner.closed {
            return Err(DocumentError::new("cancelled"));
        }
        if inner.active.contains_key(&id) {
            return Err(DocumentError::new("duplicate-task"));
        }
        if inner.active.len() >= MAX_ACTIVE {
            return Err(DocumentError::new("busy"));
        }
        if data.len() >= FILE_LIMIT {
            return Err(DocumentError::new("size"));
        }
        Ok(start_task(
            &mut inner,
            self.inner.clone(),
            id,
            DocumentPayload {
                name,
                data,
                inspection,
                language,
                ocr,
            },
        ))
    }

    pub fn parse(&self, input: ParseInput) -> Result<DocumentResult> {
        self.begin_parse(input)?.finish()
    }

    pub fn status(&self, id: &str) -> DocumentStatus {
        let inner = self.lock();
        let active = inner.active.get(id);
        DocumentStatus {
            active: active.is_some(),
            page: active.map_or(0, |task| task.page),
            total: active.map_or(0, |task| task.total),
        }
    }

    pub fn cancel(&self, id: &str) -> bool {
        let mut inner = self.lock();
        let upload = inner.uploads.remove(id).is_some();
        if upload && inner.uploads.is_empty() {
            self.unregister_expiry();
        }
        let active = inner.active.get(id);
        if let Some(active) = active {
            active.cancelled.store(true, Ordering::SeqCst);
        }
        upload || active.is_some()
    }

    pub fn close(&self) {
        let mut inner = self.lock();
        inner.closed = true;
        inner.uploads.clear();
        self.unregister_expiry();
        for task in inner.active.values() {
            task.cancelled.store(true, Ordering::SeqCst);
        }
    }
}

fn start_task(
    inner: &mut Inner,
    manager: Arc<Mutex<Inner>>,
    id: String,
    payload: DocumentPayload,
) -> RunningTask {
    inner.generation += 1;
    let generation = inner.generation;
    let cancelled = Arc::new(AtomicBool::new(false));
    inner.active.insert(
        id.clone(),
        Active {
            cancelled: cancelled.clone(),
            page: 0,
            total: 0,
            generation,
        },
    );
    RunningTask {
        manager,
        id,
        name: payload.name,
        data: payload.data,
        inspection: payload.inspection,
        language: payload.language,
        ocr: payload.ocr,
        cancelled,
        generation,
    }
}

pub struct RunningTask {
    manager: Arc<Mutex<Inner>>,
    id: String,
    name: String,
    data: Vec<u8>,
    inspection: Option<Inspection>,
    language: Option<String>,
    ocr: bool,
    cancelled: Arc<AtomicBool>,
    generation: u64,
}

impl RunningTask {
    pub fn finish(self) -> Result<DocumentResult> {
        self.finish_with_cancel(|| false)
    }

    /// Also observe the caller's cancellation source. PDF extraction checks it
    /// between pages; Office extraction currently checks at start and finish.
    pub fn finish_with_cancel(self, caller_cancelled: impl Fn() -> bool) -> Result<DocumentResult> {
        if self.cancelled.load(Ordering::SeqCst) || caller_cancelled() {
            return Err(DocumentError::new("cancelled"));
        }
        let result = parse_bytes(
            &self.name,
            &self.data,
            self.inspection,
            self.language.as_deref(),
            self.ocr,
            |page, total| {
                if self.cancelled.load(Ordering::SeqCst) || caller_cancelled() {
                    return Err(DocumentError::new("cancelled"));
                }
                let mut inner = self
                    .manager
                    .lock()
                    .unwrap_or_else(|poisoned| poisoned.into_inner());
                if let Some(active) = inner.active.get_mut(&self.id) {
                    if active.generation == self.generation {
                        active.page = page;
                        active.total = total;
                    }
                }
                Ok(())
            },
        );
        if self.cancelled.load(Ordering::SeqCst) || caller_cancelled() {
            return Err(DocumentError::new("cancelled"));
        }
        result
    }

    pub fn cancelled(&self) -> bool {
        self.cancelled.load(Ordering::SeqCst)
    }
}

impl Drop for RunningTask {
    fn drop(&mut self) {
        let mut inner = self
            .manager
            .lock()
            .unwrap_or_else(|poisoned| poisoned.into_inner());
        if inner
            .active
            .get(&self.id)
            .is_some_and(|task| task.generation == self.generation)
        {
            inner.active.remove(&self.id);
        }
    }
}

fn validate_id_name(id: &str, name: &str) -> Result<()> {
    if id.is_empty() || name.is_empty() {
        return Err(DocumentError::new("invalid-request"));
    }
    Ok(())
}

fn fits_file_limit(total: usize, extra: usize) -> bool {
    total.checked_add(extra).is_some_and(|sum| sum < FILE_LIMIT)
}

fn decode_canonical(input: &str) -> Result<Vec<u8>> {
    let bytes = base64::engine::general_purpose::STANDARD
        .decode(input)
        .map_err(|_| DocumentError::new("encoding"))?;
    if base64::engine::general_purpose::STANDARD.encode(&bytes) != input {
        return Err(DocumentError::new("encoding"));
    }
    Ok(bytes)
}

fn parse_bytes(
    name: &str,
    data: &[u8],
    inspection: Option<Inspection>,
    language: Option<&str>,
    ocr: bool,
    progress: impl FnMut(u32, u32) -> Result<()>,
) -> Result<DocumentResult> {
    if data.len() >= FILE_LIMIT {
        return Err(DocumentError::new("size"));
    }
    let extension = name
        .rsplit('.')
        .next()
        .unwrap_or_default()
        .to_ascii_lowercase();
    let is_pdf = extension == "pdf";
    let is_office = matches!(
        extension.as_str(),
        "doc" | "docx" | "xls" | "xlsx" | "ppt" | "pptx"
    );
    let is_text = matches!(
        extension.as_str(),
        "txt"
            | "md"
            | "csv"
            | "json"
            | "js"
            | "ts"
            | "tsx"
            | "jsx"
            | "py"
            | "html"
            | "css"
            | "yaml"
            | "yml"
            | "xml"
            | "log"
            | "sql"
            | "rs"
            | "go"
            | "java"
            | "c"
            | "cpp"
            | "h"
    );
    if !is_pdf && !is_office && !is_text {
        return Err(DocumentError::new("unsupported"));
    }
    if let Some(inspection) = inspection {
        if !is_pdf {
            return Err(DocumentError::new("unsupported"));
        }
        if !data.starts_with(b"%PDF-") {
            return Err(DocumentError::new("format"));
        }
        if inspection.pages {
            #[cfg(feature = "pdf")]
            return pdf_backend::inspect(data);
            #[cfg(not(feature = "pdf"))]
            return Err(DocumentError::new("backend-unavailable"));
        }
        return Ok(DocumentResult {
            text: String::new(),
            warnings: Vec::new(),
            pages: None,
            inspected: Some(true),
        });
    }
    if is_pdf {
        if !data.starts_with(b"%PDF-") {
            return Err(DocumentError::new("format"));
        }
        #[cfg(feature = "pdf")]
        return pdf_backend::extract(data, language.unwrap_or("auto"), ocr, progress);
        #[cfg(not(feature = "pdf"))]
        return Err(DocumentError::new("backend-unavailable"));
    }
    if is_office {
        let valid_signature = match extension.as_str() {
            "doc" | "xls" | "ppt" => {
                data.starts_with(&[0xd0, 0xcf, 0x11, 0xe0, 0xa1, 0xb1, 0x1a, 0xe1])
            }
            "docx" | "xlsx" | "pptx" => {
                data.starts_with(b"PK\x03\x04")
                    || data.starts_with(b"PK\x05\x06")
                    || data.starts_with(b"PK\x07\x08")
                    || data.starts_with(&[0xd0, 0xcf, 0x11, 0xe0, 0xa1, 0xb1, 0x1a, 0xe1])
            }
            _ => false,
        };
        if !valid_signature {
            return Err(DocumentError::new("format"));
        }
        #[cfg(feature = "office")]
        return office_backend::extract(data, &extension);
        #[cfg(not(feature = "office"))]
        return Err(DocumentError::new("backend-unavailable"));
    }
    let _ = progress;
    let _ = language;
    let _ = ocr;
    let text = std::str::from_utf8(data).map_err(|_| DocumentError::new("format"))?;
    // TextDecoder("utf-8") removes a leading BOM by default.
    let text = text.strip_prefix('\u{feff}').unwrap_or(text);
    if text.contains('\0') {
        return Err(DocumentError::new("format"));
    }
    // JavaScript's string length counts UTF-16 code units.
    if text.encode_utf16().count() > TEXT_LIMIT {
        return Err(DocumentError::new("text-limit"));
    }
    if text.chars().all(is_js_trim_whitespace) {
        return Err(DocumentError::new("empty"));
    }
    Ok(DocumentResult {
        text: text.to_owned(),
        warnings: Vec::new(),
        pages: None,
        inspected: None,
    })
}

fn is_js_trim_whitespace(character: char) -> bool {
    matches!(character, '\u{0009}'..='\u{000d}' | '\u{0020}' | '\u{00a0}' | '\u{1680}'
        | '\u{2000}'..='\u{200a}' | '\u{2028}' | '\u{2029}' | '\u{202f}'
        | '\u{205f}' | '\u{3000}' | '\u{feff}')
}

/// Pure RPC-shaped dispatcher. The HTTP host adds its own {input} envelope and
/// maps errors to { type: "document", data: { code } }.
#[derive(Clone, Default)]
pub struct DocumentService {
    tasks: DocumentTasks,
}

impl DocumentService {
    pub fn new(tasks: DocumentTasks) -> Self {
        Self { tasks }
    }
    pub fn tasks(&self) -> &DocumentTasks {
        &self.tasks
    }

    pub fn call(&self, method: &str, input: Value) -> Result<Value> {
        fn decode<T: for<'de> Deserialize<'de>>(input: Value) -> Result<T> {
            serde_json::from_value(input).map_err(|_| DocumentError::new("invalid-request"))
        }
        match method {
            "info" => {
                let _: EmptyInput = decode(input)?;
                Ok(json!({ "version": env!("CARGO_PKG_VERSION") }))
            }
            "open" => Ok(json!(self.tasks.open(decode(input)?)?)),
            "append" => Ok(json!(self.tasks.append(decode(input)?)?)),
            "run" => {
                let input: TaskInput = decode(input)?;
                Ok(json!(self.tasks.run(&input.id)?))
            }
            "parse" => Ok(json!(self.tasks.parse(decode(input)?)?)),
            "cancel" => {
                let input: TaskInput = decode(input)?;
                Ok(json!(self.tasks.cancel(&input.id)))
            }
            "status" => {
                let input: TaskInput = decode(input)?;
                Ok(json!(self.tasks.status(&input.id)))
            }
            _ => Err(DocumentError::new("method-not-found")),
        }
    }
}

#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
struct EmptyInput {}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn file_limit_is_exclusive_and_overflow_safe() {
        assert!(fits_file_limit(FILE_LIMIT - 2, 1));
        assert!(!fits_file_limit(FILE_LIMIT - 1, 1));
        assert!(!fits_file_limit(usize::MAX, 1));
    }

    #[test]
    fn uploads_expire_without_another_api_call() {
        let tasks = DocumentTasks::with_timeout(Duration::from_millis(35));
        let chunk = base64::engine::general_purpose::STANDARD.encode(vec![b'x'; 512_000]);
        for index in 0..MAX_ACTIVE {
            let id = format!("idle-{index}");
            tasks
                .open(OpenInput {
                    id: id.clone(),
                    name: "a.txt".into(),
                    inspection: None,
                    language: None,
                    ocr: false,
                })
                .unwrap();
            tasks
                .append(AppendInput {
                    id,
                    base64: chunk.clone(),
                })
                .unwrap();
        }
        let retained = {
            let inner = tasks.inner.lock().unwrap();
            inner
                .uploads
                .values()
                .map(|upload| upload.data.len())
                .sum::<usize>()
        };
        assert_eq!(retained, MAX_ACTIVE * 512_000);
        let deadline = Instant::now() + Duration::from_secs(2);
        loop {
            // Inspect the private state: calling status/open here would merely
            // prove their old lazy expiration path, not the independent timer.
            let inner = tasks.inner.lock().unwrap();
            if inner.uploads.is_empty() {
                break;
            }
            drop(inner);
            assert!(
                Instant::now() < deadline,
                "expired upload bytes remained allocated"
            );
            thread::sleep(Duration::from_millis(5));
        }
    }

    #[test]
    fn old_expiry_cannot_remove_reused_id_and_close_releases_uploads() {
        let tasks = DocumentTasks::with_timeout(Duration::from_millis(300));
        let input = || OpenInput {
            id: "reused".into(),
            name: "a.txt".into(),
            inspection: None,
            language: None,
            ocr: false,
        };
        tasks.open(input()).unwrap();
        let old_deadline = tasks.inner.lock().unwrap().uploads["reused"].expires_at;
        thread::sleep(Duration::from_millis(150));
        assert!(tasks.cancel("reused"));
        tasks.open(input()).unwrap();
        tasks
            .append(AppendInput {
                id: "reused".into(),
                base64: base64::engine::general_purpose::STANDARD.encode("new"),
            })
            .unwrap();
        let new_deadline = tasks.inner.lock().unwrap().uploads["reused"].expires_at;
        assert!(new_deadline > old_deadline);
        let until_old_deadline = old_deadline
            .checked_add(Duration::from_millis(20))
            .unwrap()
            .saturating_duration_since(Instant::now());
        thread::sleep(until_old_deadline);
        assert!(
            Instant::now() < new_deadline,
            "test exceeded the replacement deadline"
        );
        assert_eq!(tasks.run("reused").unwrap().text, "new");

        tasks.open(input()).unwrap();
        tasks
            .append(AppendInput {
                id: "reused".into(),
                base64: base64::engine::general_purpose::STANDARD.encode("discard"),
            })
            .unwrap();
        tasks.close();
        assert!(tasks.inner.lock().unwrap().uploads.is_empty());
        assert_eq!(tasks.open(input()).unwrap_err().code(), "cancelled");
    }

    #[test]
    fn expiry_worker_does_not_keep_dropped_manager_alive() {
        let tasks = DocumentTasks::with_timeout(Duration::from_secs(5));
        tasks
            .open(OpenInput {
                id: "drop".into(),
                name: "a.txt".into(),
                inspection: None,
                language: None,
                ocr: false,
            })
            .unwrap();
        let weak = Arc::downgrade(&tasks.inner);
        drop(tasks);
        let deadline = Instant::now() + Duration::from_secs(1);
        while weak.upgrade().is_some() {
            assert!(Instant::now() < deadline, "reaper retained dropped manager");
            thread::sleep(Duration::from_millis(2));
        }
    }
}
