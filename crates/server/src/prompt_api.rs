//! Narrow compatibility for the old session.prompt endpoint. Inline media is
//! translated to durable versioned parts so it actually reaches the model.
//! Unresolved URI files and agents fail before inbox admission. Explicit
//! skill IDs are resolved only from the current Linden-owned catalog.

use super::pre_session::WorkLeasePermit;
use super::skill_catalog;
use super::{
    lock_store, new_id, now_ms, turn, Admission, AdmitInbox, ApiError, Body, Delivery, InboxKind,
    Request, Response, ServerState,
};
use axum::body::to_bytes;
use axum::http::{header, StatusCode};
use axum::response::IntoResponse;
use axum::Json;
use base64::Engine;
use cap_std::fs::{Dir, OpenOptions as CapOpenOptions};
use cap_std::{ambient_authority, fs::OpenOptionsExt};
use linden_protocol::TextProtocol;
use linden_session_store::{
    media_validate::valid_office_archive, SessionInfo, SessionMode, SessionStore,
};
use linden_skills::Skill;
use serde_json::{json, Map, Value};
use std::collections::HashSet;
use std::io::Read;
use std::path::{Component, Path, PathBuf};
use std::time::{Duration, Instant};
use url::Url;

// The host validates at most 50 MB of decoded media before this route.
// Its JSON representation may be approximately 4/3 as large.
const MAX_PROMPT_BYTES: usize = 70_000_000;
const MAX_NON_MEDIA_BYTES: usize = 2_000_000;
const MAX_MEDIA_BYTES: usize = 50_000_000;
const MAX_FILES: usize = 256;
const MAX_URI_FILE_BYTES: usize = 20 * 1024 * 1024;
const MAX_DIRECTORY_ENTRIES: usize = 100_000;
const MAX_SKILL_ATTACHMENTS: usize = 16;
const MAX_SKILL_CONTEXT_BYTES: usize = 512 * 1024;

struct InlineFile {
    public: Value,
    part: Value,
    byte_count: usize,
}

struct PromptInput {
    id: String,
    text: String,
    files: Vec<InlineFile>,
    skills: Vec<Value>,
    metadata: Option<Map<String, Value>>,
    delivery: Delivery,
    resume: bool,
}

#[cfg(test)]
mod admission_race_test_hook {
    use std::collections::HashMap;
    use std::sync::{mpsc, Arc, Mutex, OnceLock};

    struct Pause {
        reached: mpsc::Sender<()>,
        resume: Mutex<mpsc::Receiver<()>>,
    }

    static PAUSES: OnceLock<Mutex<HashMap<String, Arc<Pause>>>> = OnceLock::new();

    fn slots() -> &'static Mutex<HashMap<String, Arc<Pause>>> {
        PAUSES.get_or_init(|| Mutex::new(HashMap::new()))
    }

    pub(super) struct PauseGuard(String);

    impl Drop for PauseGuard {
        fn drop(&mut self) {
            slots().lock().unwrap().remove(&self.0);
        }
    }

    pub(super) fn install(session_id: &str) -> (mpsc::Receiver<()>, mpsc::Sender<()>, PauseGuard) {
        let (reached, wait_for_reached) = mpsc::channel();
        let (resume, wait_for_resume) = mpsc::channel();
        slots().lock().unwrap().insert(
            session_id.to_owned(),
            Arc::new(Pause {
                reached,
                resume: Mutex::new(wait_for_resume),
            }),
        );
        (wait_for_reached, resume, PauseGuard(session_id.to_owned()))
    }

    pub(super) fn pause(session_id: &str) {
        let selected = slots().lock().unwrap().get(session_id).cloned();
        if let Some(selected) = selected {
            let _ = selected.reached.send(());
            let _ = selected.resume.lock().unwrap().recv();
        }
    }
}

fn media_kind(mime: &str, bytes: &[u8]) -> Result<&'static str, ApiError> {
    // BMFF uses the same ftyp marker for MP4, QuickTime and AVIF. The major
    // brand distinguishes them before the declared data URI type is trusted.
    let brand = if bytes.get(4..8) == Some(b"ftyp".as_slice()) {
        bytes.get(8..12)
    } else {
        None
    };
    let valid = match mime {
        "image/png" => bytes.starts_with(&[137, 80, 78, 71, 13, 10, 26, 10]),
        "image/jpeg" => bytes.starts_with(&[255, 216, 255]),
        "image/webp" => bytes.starts_with(b"RIFF") && bytes.get(8..12) == Some(b"WEBP"),
        "image/gif" => bytes.starts_with(b"GIF87a") || bytes.starts_with(b"GIF89a"),
        "image/avif" => brand.is_some_and(|value| value == b"avif" || value == b"avis"),
        "application/pdf" => bytes.starts_with(b"%PDF-"),
        "video/mp4" => {
            brand.is_some_and(|value| value != b"qt  " && value != b"avif" && value != b"avis")
        }
        "video/quicktime" => brand == Some(b"qt  ".as_slice()),
        "video/webm" => bytes.starts_with(&[26, 69, 223, 163]),
        "audio/mpeg" => bytes.starts_with(b"ID3") || mp3_frame(bytes),
        "audio/aac" => adts_frame(bytes),
        "audio/wav" => bytes.starts_with(b"RIFF") && bytes.get(8..12) == Some(b"WAVE"),
        "audio/ogg" => bytes.starts_with(b"OggS"),
        "audio/flac" => bytes.starts_with(b"fLaC"),
        "audio/mp4" => brand.is_some(),
        "application/vnd.openxmlformats-officedocument.wordprocessingml.document"
        | "application/vnd.openxmlformats-officedocument.spreadsheetml.sheet"
        | "application/vnd.openxmlformats-officedocument.presentationml.presentation" => {
            valid_office_archive(mime, bytes)
        }
        _ => {
            return Err(ApiError::unavailable_reason(
                "Attachment media type is not supported",
            ));
        }
    };
    if !valid {
        return Err(ApiError::invalid(
            "Attachment content does not match its media type",
        ));
    }
    Ok(if mime.starts_with("image/") {
        "image"
    } else if mime.starts_with("video/") {
        "video"
    } else if mime.starts_with("audio/") {
        "audio"
    } else {
        "document"
    })
}

/// An MPEG audio frame: eleven sync bits and a layer other than the reserved one (which ADTS AAC uses).
fn mp3_frame(bytes: &[u8]) -> bool {
    bytes.len() > 1 && bytes[0] == 0xFF && bytes[1] & 0xE0 == 0xE0 && bytes[1] & 0x06 != 0
}

/// An ADTS AAC frame: twelve sync bits and layer 0.
fn adts_frame(bytes: &[u8]) -> bool {
    bytes.len() > 1 && bytes[0] == 0xFF && bytes[1] & 0xF6 == 0xF0
}

pub(super) struct AttachmentRoot {
    path: PathBuf,
    handle: Dir,
}

impl AttachmentRoot {
    pub(super) fn open(path: &Path) -> Result<Self, ApiError> {
        if !path.is_absolute()
            || path
                .components()
                .any(|part| matches!(part, Component::ParentDir))
        {
            return Err(ApiError::unavailable_reason(
                "Attachment directory is not authorized",
            ));
        }
        #[cfg(unix)]
        {
            let mut handle = Dir::open_ambient_dir("/", ambient_authority())
                .map_err(|_| ApiError::unavailable_reason("Attachment directory is unavailable"))?;
            for part in path.components() {
                match part {
                    Component::RootDir => {}
                    Component::Normal(name) => {
                        handle = open_nofollow_directory(&handle, name)?;
                    }
                    _ => {
                        return Err(ApiError::unavailable_reason(
                            "Attachment directory is not authorized",
                        ));
                    }
                }
            }
            Ok(Self {
                path: path.to_owned(),
                handle,
            })
        }
        #[cfg(not(unix))]
        {
            let _ = path;
            Err(ApiError::unavailable_reason(
                "URI attachments need a no-follow directory handle",
            ))
        }
    }

    pub(super) fn into_directory(self) -> Dir {
        self.handle
    }

    pub(super) fn open_relative_file(
        &self,
        relative: &Path,
    ) -> Result<cap_std::fs::File, ApiError> {
        #[cfg(unix)]
        {
            let mut parent = self
                .handle
                .try_clone()
                .map_err(|_| ApiError::unavailable_reason("Attachment directory is unavailable"))?;
            let components = relative.components().collect::<Vec<_>>();
            let (last, ancestors) = components
                .split_last()
                .ok_or_else(|| ApiError::invalid("Attachment path must name a file"))?;
            for part in ancestors {
                let Component::Normal(name) = part else {
                    return Err(ApiError::invalid("Invalid attachment path"));
                };
                parent = open_nofollow_directory(&parent, name)?;
            }
            let Component::Normal(name) = last else {
                return Err(ApiError::invalid("Invalid attachment path"));
            };
            open_nofollow_file(&parent, name)
        }
        #[cfg(not(unix))]
        {
            let _ = relative;
            Err(ApiError::unavailable_reason(
                "URI attachments need no-follow file access",
            ))
        }
    }
}

#[cfg(unix)]
pub(super) fn open_nofollow_directory(
    parent: &Dir,
    name: &std::ffi::OsStr,
) -> Result<Dir, ApiError> {
    let mut options = CapOpenOptions::new();
    options
        .read(true)
        .custom_flags(libc::O_NOFOLLOW | libc::O_DIRECTORY | libc::O_NONBLOCK);
    let file = parent
        .open_with(name, &options)
        .map_err(|_| ApiError::unavailable_reason("Attachment path is unavailable"))?;
    if !file.metadata().is_ok_and(|metadata| metadata.is_dir()) {
        return Err(ApiError::unavailable_reason(
            "Attachment path is not a directory",
        ));
    }
    Ok(Dir::from_std_file(file.into_std()))
}

#[cfg(unix)]
fn open_nofollow_file(parent: &Dir, name: &std::ffi::OsStr) -> Result<cap_std::fs::File, ApiError> {
    let mut options = CapOpenOptions::new();
    options
        .read(true)
        .custom_flags(libc::O_NOFOLLOW | libc::O_NONBLOCK);
    let file = parent
        .open_with(name, &options)
        .map_err(|_| ApiError::unavailable_reason("Attachment path is unavailable"))?;
    if !file.metadata().is_ok_and(|metadata| metadata.is_file()) {
        return Err(ApiError::unavailable_reason(
            "Attachment is not a regular file",
        ));
    }
    Ok(file)
}

fn file_uri_path(
    uri: &str,
    root: &AttachmentRoot,
) -> Result<(PathBuf, Option<usize>, Option<usize>), ApiError> {
    let url = Url::parse(uri).map_err(|_| ApiError::invalid("Invalid file attachment URI"))?;
    if url.scheme() != "file"
        || url.host_str().is_some_and(|host| !host.is_empty())
        || url.fragment().is_some()
    {
        return Err(ApiError::invalid("Invalid file attachment URI"));
    }
    let mut start = None;
    let mut end = None;
    for (key, value) in url.query_pairs() {
        let parsed = value
            .parse::<usize>()
            .ok()
            .filter(|number| *number > 0)
            .ok_or_else(|| ApiError::invalid("Invalid attachment line range"))?;
        match key.as_ref() {
            "start" if start.replace(parsed).is_none() => {}
            "end" if end.replace(parsed).is_none() => {}
            _ => return Err(ApiError::invalid("Invalid attachment line range")),
        }
    }
    let path = url
        .to_file_path()
        .map_err(|_| ApiError::invalid("Invalid file attachment URI"))?;
    if path.to_string_lossy().contains('\\')
        || path
            .components()
            .any(|part| matches!(part, Component::ParentDir))
    {
        return Err(ApiError::invalid("Invalid file attachment path"));
    }
    let relative = path.strip_prefix(&root.path).map_err(|_| {
        ApiError::unavailable_reason("Attachment is outside the authorized work folder")
    })?;
    if relative
        .components()
        .any(|part| !matches!(part, Component::Normal(_)))
        && !relative.as_os_str().is_empty()
    {
        return Err(ApiError::invalid("Invalid file attachment path"));
    }
    Ok((relative.to_owned(), start, end))
}

fn directory_listing(directory: &Dir) -> Result<Vec<u8>, ApiError> {
    let mut entries = Vec::new();
    let listing = directory
        .entries()
        .map_err(|_| ApiError::unavailable_reason("Attachment directory cannot be listed"))?;
    for entry in listing {
        if entries.len() >= MAX_DIRECTORY_ENTRIES {
            return Err(ApiError::invalid(
                "Attachment directory exceeds entry budget",
            ));
        }
        let entry = entry
            .map_err(|_| ApiError::unavailable_reason("Attachment directory cannot be listed"))?;
        let file_type = entry
            .file_type()
            .map_err(|_| ApiError::unavailable_reason("Attachment directory cannot be listed"))?;
        if !file_type.is_dir() && !file_type.is_file() {
            continue;
        }
        let name = entry.file_name().into_string().map_err(|_| {
            ApiError::unavailable_reason("Attachment directory contains an unreadable name")
        })?;
        entries.push((!file_type.is_dir(), name));
    }
    entries.sort();
    let mut result = String::new();
    for (index, (file, name)) in entries.iter().enumerate() {
        if index > 0 {
            result.push('\n');
        }
        result.push_str(name);
        if !file {
            result.push(std::path::MAIN_SEPARATOR);
        }
        if result.len() > MAX_URI_FILE_BYTES {
            return Err(ApiError::invalid("Attachment exceeds file byte budget"));
        }
    }
    Ok(result.into_bytes())
}

pub(super) fn sniff_file_mime(bytes: &[u8]) -> Option<&'static str> {
    let brand = bytes
        .get(4..8)
        .filter(|marker| *marker == b"ftyp")
        .and_then(|_| bytes.get(8..12));
    if bytes.starts_with(&[137, 80, 78, 71, 13, 10, 26, 10]) {
        Some("image/png")
    } else if bytes.starts_with(&[255, 216, 255]) {
        Some("image/jpeg")
    } else if bytes.starts_with(b"GIF87a") || bytes.starts_with(b"GIF89a") {
        Some("image/gif")
    } else if bytes.starts_with(b"RIFF") && bytes.get(8..12) == Some(b"WEBP") {
        Some("image/webp")
    } else if brand.is_some_and(|brand| brand == b"avif" || brand == b"avis") {
        Some("image/avif")
    } else if brand == Some(b"qt  ".as_slice()) {
        Some("video/quicktime")
    } else if brand == Some(b"M4A ".as_slice()) {
        Some("audio/mp4")
    } else if brand.is_some() {
        Some("video/mp4")
    } else if bytes.starts_with(&[26, 69, 223, 163]) {
        Some("video/webm")
    } else if bytes.starts_with(b"RIFF") && bytes.get(8..12) == Some(b"WAVE") {
        Some("audio/wav")
    } else if bytes.starts_with(b"OggS") {
        Some("audio/ogg")
    } else if bytes.starts_with(b"fLaC") {
        Some("audio/flac")
    } else if bytes.starts_with(b"ID3") || mp3_frame(bytes) {
        Some("audio/mpeg")
    } else if adts_frame(bytes) {
        Some("audio/aac")
    } else if bytes.starts_with(b"%PDF-") {
        Some("application/pdf")
    } else if bytes.starts_with(b"PK\x03\x04") {
        let mut matched = None;
        for mime in [
            "application/vnd.openxmlformats-officedocument.wordprocessingml.document",
            "application/vnd.openxmlformats-officedocument.spreadsheetml.sheet",
            "application/vnd.openxmlformats-officedocument.presentationml.presentation",
        ] {
            if valid_office_archive(mime, bytes) {
                if matched.is_some() {
                    return None;
                }
                matched = Some(mime);
            }
        }
        matched
    } else if !bytes.contains(&0)
        && std::str::from_utf8(bytes).is_ok()
        && bytes
            .iter()
            .filter(|byte| **byte < 9 || (**byte > 13 && **byte < 32))
            .count()
            * 10
            <= bytes.len() * 3
    {
        Some("text/plain")
    } else {
        None
    }
}

fn read_uri_attachment(
    uri: &str,
    roots: &[AttachmentRoot],
) -> Result<(Vec<u8>, &'static str, String), ApiError> {
    let path = Url::parse(uri)
        .map_err(|_| ApiError::invalid("Invalid file attachment URI"))?
        .to_file_path()
        .map_err(|_| ApiError::invalid("Invalid file attachment URI"))?;
    let root = roots
        .iter()
        .filter(|root| path.starts_with(&root.path))
        .max_by_key(|root| root.path.components().count())
        .ok_or_else(|| {
            ApiError::unavailable_reason("Attachment is outside the authorized work folders")
        })?;
    let (relative, start, end) = file_uri_path(uri, root)?;
    let basename = path
        .file_name()
        .and_then(|name| name.to_str())
        .ok_or_else(|| ApiError::invalid("Attachment name is not valid UTF-8"))?
        .to_owned();
    #[cfg(unix)]
    {
        let mut parent = root
            .handle
            .try_clone()
            .map_err(|_| ApiError::unavailable_reason("Attachment directory is unavailable"))?;
        let components = relative.components().collect::<Vec<_>>();
        let (last, ancestors) = components
            .split_last()
            .ok_or_else(|| ApiError::invalid("Attachment path must name a file or folder"))?;
        for part in ancestors {
            let Component::Normal(name) = part else {
                return Err(ApiError::invalid("Invalid attachment path"));
            };
            parent = open_nofollow_directory(&parent, name)?;
        }
        let Component::Normal(name) = last else {
            return Err(ApiError::invalid("Invalid attachment path"));
        };
        let kind = parent
            .symlink_metadata(name)
            .map_err(|_| ApiError::unavailable_reason("Attachment path is unavailable"))?;
        if kind.file_type().is_symlink() {
            return Err(ApiError::unavailable_reason(
                "Attachment symbolic links are not allowed",
            ));
        }
        if kind.is_dir() {
            if start.is_some() || end.is_some() {
                return Err(ApiError::invalid(
                    "Directory attachment cannot have a line range",
                ));
            }
            let child = open_nofollow_directory(&parent, name)?;
            return Ok((
                directory_listing(&child)?,
                "application/x-directory",
                basename,
            ));
        }
        let mut file = open_nofollow_file(&parent, name)?;
        if file
            .metadata()
            .is_ok_and(|metadata| metadata.len() > MAX_URI_FILE_BYTES as u64)
        {
            return Err(ApiError::invalid("Attachment exceeds file byte budget"));
        }
        let mut bytes = Vec::new();
        file.by_ref()
            .take((MAX_URI_FILE_BYTES + 1) as u64)
            .read_to_end(&mut bytes)
            .map_err(|_| ApiError::unavailable_reason("Attachment cannot be read"))?;
        if bytes.len() > MAX_URI_FILE_BYTES {
            return Err(ApiError::invalid("Attachment exceeds file byte budget"));
        }
        let mime = sniff_file_mime(&bytes).ok_or_else(|| {
            ApiError::unavailable_reason("Attachment media type is not supported")
        })?;
        if mime == "text/plain" {
            if let Some(start) = start {
                let body = std::str::from_utf8(&bytes)
                    .map_err(|_| ApiError::invalid("Attachment text is not valid UTF-8"))?;
                bytes = body
                    .split('\n')
                    .skip(start - 1)
                    .take(end.map_or(usize::MAX, |end| end.saturating_sub(start - 1)))
                    .collect::<Vec<_>>()
                    .join("\n")
                    .into_bytes();
            }
        }
        Ok((bytes, mime, basename))
    }
    #[cfg(not(unix))]
    {
        let _ = (start, end, basename);
        Err(ApiError::unavailable_reason(
            "URI attachments need no-follow file access",
        ))
    }
}

fn valid_inline_text_name(name: &str) -> bool {
    !name.trim().is_empty()
        && name.encode_utf16().count() <= 200
        && name != "."
        && name != ".."
        && !name
            .chars()
            .any(|ch| ch.is_control() || matches!(ch, '/' | '\\'))
}

fn text_attachment_content(file: &Value, bytes: &[u8]) -> Option<String> {
    let mime = file.get("mime")?.as_str()?;
    let source = file.get("source")?;
    let uri = source.get("uri").and_then(Value::as_str);
    let name = file.get("name").and_then(Value::as_str);
    let description = file.get("description").and_then(Value::as_str);
    let body = std::str::from_utf8(bytes).ok()?;
    let label = if mime == "application/x-directory" {
        let path = Url::parse(uri?).ok()?.to_file_path().ok()?;
        format!("Attached directory: {}", path.display())
    } else if mime == "text/plain" {
        let label = match source.get("type")?.as_str()? {
            "inline" if source.as_object()?.len() == 1 && valid_inline_text_name(name?) => name?,
            "uri" => name.or(uri)?,
            _ => return None,
        };
        format!("Attached file: {label}")
    } else {
        return None;
    };
    let mut result = format!("\n\n{label}");
    if let Some(description) = description {
        result.push_str(&format!("\nDescription: {description}"));
    }
    if mime == "text/plain" || !body.is_empty() {
        result.push_str("\n\n");
        result.push_str(body);
    }
    Some(result)
}

#[cfg(test)]
fn parse_file(value: &Value) -> Result<InlineFile, ApiError> {
    parse_file_with_root(value, None)
}

/// Reads one attachment. Whether the selected model takes it is decided by the model's catalogued input types (from the
/// gateway's file rules), not by its protocol: every protocol can carry every kind of file.
fn parse_file_with_root(
    value: &Value,
    roots: Option<&[AttachmentRoot]>,
) -> Result<InlineFile, ApiError> {
    let object = value
        .as_object()
        .ok_or_else(|| ApiError::invalid("Invalid session prompt file"))?;
    if object
        .keys()
        .any(|key| !matches!(key.as_str(), "uri" | "name" | "description" | "mention"))
    {
        return Err(ApiError::invalid("Invalid session prompt file"));
    }
    let uri = object
        .get("uri")
        .and_then(Value::as_str)
        .ok_or_else(|| ApiError::invalid("Session prompt file requires a URI"))?;
    let (mime, encoded, bytes, source, default_name) = if uri.starts_with("file://") {
        let roots = roots.ok_or_else(|| {
            ApiError::unavailable_reason("URI file attachments require a trusted host work folder")
        })?;
        let (bytes, mime, default_name) = read_uri_attachment(uri, roots)?;
        let encoded = base64::engine::general_purpose::STANDARD.encode(&bytes);
        (
            mime.to_owned(),
            encoded,
            bytes,
            json!({"type":"uri","uri":uri}),
            Some(default_name),
        )
    } else {
        if uri.starts_with("http://") || uri.starts_with("https://") {
            return Err(ApiError::unavailable_reason(
                "Remote URI file attachments are not supported",
            ));
        }
        let (mime, encoded) = uri
            .strip_prefix("data:")
            .and_then(|tail| tail.split_once(";base64,"))
            .ok_or_else(|| ApiError::invalid("Invalid session prompt file URI"))?;
        let bytes = base64::engine::general_purpose::STANDARD
            .decode(encoded)
            .map_err(|_| ApiError::invalid("Invalid attachment base64 data"))?;
        if bytes.is_empty() || base64::engine::general_purpose::STANDARD.encode(&bytes) != encoded {
            return Err(ApiError::invalid("Invalid attachment base64 data"));
        }
        (
            mime.to_owned(),
            encoded.to_owned(),
            bytes,
            json!({"type":"inline"}),
            None,
        )
    };
    let kind = if mime == "text/plain" {
        "text"
    } else if mime == "application/x-directory" {
        "directory"
    } else {
        media_kind(&mime, &bytes)?
    };
    if kind == "directory" && source["type"] != "uri" {
        return Err(ApiError::unavailable_reason(
            "Inline directory attachments are not supported",
        ));
    }
    let name = match object.get("name") {
        None => default_name,
        Some(Value::String(value)) if !value.is_empty() && value.encode_utf16().count() <= 200 => {
            Some(value.clone())
        }
        _ => return Err(ApiError::invalid("Invalid session prompt file name")),
    };
    if kind == "text"
        && source["type"] == "inline"
        && !name.as_deref().is_some_and(valid_inline_text_name)
    {
        return Err(ApiError::invalid(
            "Inline text attachment requires a valid file name",
        ));
    }
    let description = match object.get("description") {
        None => None,
        Some(Value::String(value)) if value.len() <= 400_000 => Some(value.clone()),
        _ => return Err(ApiError::invalid("Invalid session prompt file description")),
    };
    let mention = match object.get("mention") {
        None => None,
        Some(Value::Object(value))
            if value.len() == 3
                && value.get("start").and_then(Value::as_u64).is_some()
                && value.get("end").and_then(Value::as_u64).is_some()
                && value["start"].as_u64() < value["end"].as_u64()
                && value
                    .get("text")
                    .and_then(Value::as_str)
                    .is_some_and(|v| !v.is_empty()) =>
        {
            Some(Value::Object(value.clone()))
        }
        _ => return Err(ApiError::invalid("Invalid session prompt file mention")),
    };
    let mut public = json!({
        "data": encoded,
        "mime": mime,
        "source": source,
    });
    if let Some(name) = &name {
        public["name"] = json!(name);
    }
    if let Some(description) = &description {
        public["description"] = json!(description);
    }
    if let Some(mention) = mention {
        public["mention"] = mention;
    }
    let part = if matches!(kind, "text" | "directory") {
        let content = text_attachment_content(&public, &bytes)
            .ok_or_else(|| ApiError::invalid("Attachment text is not valid UTF-8"))?;
        json!({"type":"text","text":content})
    } else {
        json!({
            "type": "media",
            "kind": kind,
            "mime_type": mime,
            "location": format!("data:{mime};base64,{encoded}"),
            "filename": name
        })
    };
    Ok(InlineFile {
        public,
        part,
        byte_count: bytes.len(),
    })
}

#[derive(Clone)]
struct SkillRequest {
    id: String,
    mention: Option<Value>,
}

fn valid_skill_id(id: &str) -> bool {
    !id.is_empty()
        && id.len() <= 200
        && id != "."
        && id != ".."
        && !id
            .chars()
            .any(|ch| ch.is_control() || matches!(ch, '/' | '\\'))
}

fn valid_mention(mention: &Value, text: &str) -> bool {
    let Some(object) = mention.as_object() else {
        return false;
    };
    if object
        .keys()
        .any(|key| !matches!(key.as_str(), "start" | "end" | "text"))
    {
        return false;
    }
    let (Some(start), Some(end), Some(label)) = (
        mention["start"]
            .as_u64()
            .and_then(|value| usize::try_from(value).ok()),
        mention["end"]
            .as_u64()
            .and_then(|value| usize::try_from(value).ok()),
        mention["text"].as_str(),
    ) else {
        return false;
    };
    if start >= end || label.is_empty() || label.len() > 512 {
        return false;
    }
    let chars: Vec<_> = text.encode_utf16().collect();
    end <= chars.len() && chars[start..end] == label.encode_utf16().collect::<Vec<_>>()
}

fn parse_skill_requests(value: Option<&Value>, text: &str) -> Result<Vec<SkillRequest>, ApiError> {
    let items = match value {
        None => return Ok(Vec::new()),
        Some(Value::Array(items)) if items.len() <= MAX_SKILL_ATTACHMENTS => items,
        _ => return Err(ApiError::invalid("Invalid session prompt skills")),
    };
    let mut seen = HashSet::new();
    items
        .iter()
        .map(|item| {
            let object = item
                .as_object()
                .ok_or_else(|| ApiError::invalid("Invalid session prompt skill"))?;
            if object
                .keys()
                .any(|key| !matches!(key.as_str(), "id" | "name" | "text" | "mention"))
            {
                return Err(ApiError::invalid("Invalid session prompt skill"));
            }
            let id = item["id"]
                .as_str()
                .filter(|id| valid_skill_id(id) && seen.insert(*id))
                .ok_or_else(|| ApiError::invalid("Invalid session prompt skill ID"))?
                .to_owned();
            // The host may include a cached name/body. It is never trusted
            // as executable content; the current managed catalog wins.
            if ["name", "text"]
                .iter()
                .any(|field| item.get(*field).is_some_and(|value| !value.is_string()))
            {
                return Err(ApiError::invalid("Invalid session prompt skill"));
            }
            let mention = match item.get("mention") {
                None | Some(Value::Null) => None,
                Some(mention) if valid_mention(mention, text) => Some(mention.clone()),
                Some(_) => return Err(ApiError::invalid("Invalid session prompt skill mention")),
            };
            Ok(SkillRequest { id, mention })
        })
        .collect()
}

#[cfg(test)]
fn parse(input: Value, protocol: Option<TextProtocol>) -> Result<PromptInput, ApiError> {
    parse_with_root(input, protocol, None, None)
}

fn parse_delivery(value: Option<&Value>) -> Result<Delivery, ApiError> {
    match value {
        None => Ok(Delivery::Steer),
        Some(Value::String(value)) if value == "steer" => Ok(Delivery::Steer),
        Some(Value::String(value)) if value == "queue" => Ok(Delivery::Queue),
        _ => Err(ApiError::invalid("Invalid session prompt delivery")),
    }
}

fn parse_resume(value: Option<&Value>) -> Result<bool, ApiError> {
    match value {
        None => Ok(true),
        Some(Value::Bool(value)) => Ok(*value),
        _ => Err(ApiError::invalid("Invalid session prompt resume flag")),
    }
}

fn parse_with_root(
    input: Value,
    protocol: Option<TextProtocol>,
    roots: Option<&[AttachmentRoot]>,
    resolved_skills: Option<&[Skill]>,
) -> Result<PromptInput, ApiError> {
    let object = input
        .as_object()
        .ok_or_else(|| ApiError::invalid("Invalid session prompt"))?;
    if object.keys().any(|key| {
        !matches!(
            key.as_str(),
            "id" | "text" | "files" | "agents" | "skills" | "metadata" | "delivery" | "resume"
        )
    }) {
        return Err(ApiError::invalid("Invalid session prompt"));
    }
    let id = match object.get("id") {
        None => new_id("msg_"),
        Some(Value::String(id)) if id.starts_with("msg_") => id.clone(),
        _ => return Err(ApiError::invalid("Invalid session prompt ID")),
    };
    let text = object
        .get("text")
        .and_then(Value::as_str)
        .ok_or_else(|| ApiError::invalid("Session prompt requires text"))?
        .to_owned();
    match object.get("agents") {
        None => {}
        Some(Value::Array(items)) if items.is_empty() => {}
        Some(Value::Array(_)) => {
            return Err(ApiError::unavailable_reason(
                "Prompt agent attachments require per-turn agent policy support",
            ));
        }
        _ => return Err(ApiError::invalid("Invalid session prompt agents")),
    }
    let requested_skills = parse_skill_requests(object.get("skills"), &text)?;
    let skills = if requested_skills.is_empty() {
        Vec::new()
    } else {
        let resolved = resolved_skills.ok_or_else(|| {
            ApiError::unavailable_reason("Prompt skills require a trusted Linden skill catalog")
        })?;
        if resolved.len() != requested_skills.len()
            || !requested_skills
                .iter()
                .zip(resolved)
                .all(|(request, skill)| request.id == skill.id)
        {
            return Err(ApiError::unavailable_reason("Prompt skill catalog changed"));
        }
        let mut total = 0usize;
        requested_skills
            .iter()
            .zip(resolved)
            .map(|(request, skill)| {
                total = total
                    .checked_add(skill.name.len() + skill.content.len())
                    .ok_or_else(|| ApiError::invalid("Prompt skill context budget exceeded"))?;
                if total > MAX_SKILL_CONTEXT_BYTES {
                    return Err(ApiError::invalid("Prompt skill context budget exceeded"));
                }
                let mut item = json!({"id":skill.id,"name":skill.name,"text":skill.content});
                if let Some(mention) = &request.mention {
                    item["mention"] = mention.clone();
                }
                Ok(item)
            })
            .collect::<Result<Vec<_>, ApiError>>()?
    };
    let files = match object.get("files") {
        None => Vec::new(),
        Some(Value::Array(items)) if items.is_empty() => Vec::new(),
        Some(Value::Array(items)) if items.len() <= MAX_FILES => {
            // Files need a selected model to check them against.
            protocol.ok_or_else(ApiError::unavailable)?;
            let mut decoded = 0usize;
            let mut files = Vec::with_capacity(items.len());
            for item in items {
                let file = parse_file_with_root(item, roots)?;
                decoded = decoded
                    .checked_add(file.byte_count)
                    .ok_or_else(|| ApiError::invalid("Attachment budget exceeded"))?;
                if decoded > MAX_MEDIA_BYTES {
                    return Err(ApiError::invalid("Attachment budget exceeded"));
                }
                files.push(file);
            }
            files
        }
        _ => return Err(ApiError::invalid("Invalid session prompt files")),
    };
    let metadata = match object.get("metadata") {
        None => None,
        Some(Value::Object(value)) => Some(value.clone()),
        _ => return Err(ApiError::invalid("Invalid session prompt metadata")),
    };
    let delivery = parse_delivery(object.get("delivery"))?;
    let resume = parse_resume(object.get("resume"))?;
    Ok(PromptInput {
        id,
        text,
        files,
        skills,
        metadata,
        delivery,
        resume,
    })
}

fn user_message_body(input: &PromptInput, created: i64) -> Value {
    let mut body = json!({
        "id": input.id,
        "type": "user",
        "text": input.text,
        "files": input.files.iter().map(|file| file.public.clone()).collect::<Vec<_>>(),
        "agents": [],
        "skills": input.skills,
        "time": { "created": created }
    });
    if let Some(metadata) = &input.metadata {
        body["metadata"] = Value::Object(metadata.clone());
    }
    if !input.files.is_empty() || !input.skills.is_empty() {
        body["executor"] = json!({"version":1});
        if !input.skills.is_empty() {
            body["executor"]["trusted_skill_attachments"] = json!(1);
        }
        let mut parts = vec![json!({"type":"text","text":input.text})];
        parts.extend(input.files.iter().map(|file| file.part.clone()));
        body["parts"] = Value::Array(parts);
    }
    body
}

fn valid_persisted_files(body: &Value) -> bool {
    let Some(files) = body["files"].as_array() else {
        return false;
    };
    if files.is_empty() {
        return true;
    }
    if body.pointer("/executor/version") != Some(&json!(1)) {
        return false;
    }
    let Some(parts) = body["parts"].as_array() else {
        return false;
    };
    if parts.len() != files.len() + 1 || parts[0] != json!({"type":"text","text":body["text"]}) {
        return false;
    }
    files.iter().zip(parts.iter().skip(1)).all(|(file, part)| {
        let (Some(mime), Some(data)) = (file["mime"].as_str(), file["data"].as_str()) else {
            return false;
        };
        let source = &file["source"];
        let source_valid = source.as_object().is_some_and(|fields| {
            (fields.len() == 1 && source["type"] == "inline")
                || (fields.len() == 2
                    && source["type"] == "uri"
                    && source["uri"]
                        .as_str()
                        .is_some_and(|uri| uri.starts_with("file://")))
        });
        if !source_valid {
            return false;
        }
        if matches!(mime, "text/plain" | "application/x-directory") {
            if mime == "application/x-directory" && source["type"] != "uri" {
                return false;
            }
            if source["type"] == "inline"
                && (data.is_empty() || data.len() > (MAX_MEDIA_BYTES / 3 + 1) * 4)
            {
                return false;
            }
            let Ok(bytes) = base64::engine::general_purpose::STANDARD.decode(data) else {
                return false;
            };
            return (source["type"] == "uri" || !bytes.is_empty())
                && bytes.len() <= MAX_MEDIA_BYTES
                && base64::engine::general_purpose::STANDARD.encode(&bytes) == data
                && text_attachment_content(file, &bytes)
                    .is_some_and(|content| part == &json!({"type":"text","text":content}));
        }
        part["type"] == "media"
            && part["mime_type"] == mime
            && part["location"] == format!("data:{mime};base64,{data}")
            && part["filename"] == file.get("name").cloned().unwrap_or(Value::Null)
    })
}

fn valid_persisted_skills(body: &Value) -> bool {
    let Some(skills) = body["skills"].as_array() else {
        return false;
    };
    let marker = &body["executor"]["trusted_skill_attachments"];
    if skills.is_empty() {
        return marker.is_null();
    }
    if skills.len() > MAX_SKILL_ATTACHMENTS
        || marker != 1
        || body["executor"]["version"] != 1
        || body["parts"].as_array().is_none_or(|parts| {
            parts.len() != body["files"].as_array().map_or(0, Vec::len) + 1
                || parts[0] != json!({"type":"text","text":body["text"]})
        })
    {
        return false;
    }
    let mut seen = HashSet::new();
    let mut total = 0usize;
    skills.iter().all(|skill| {
        let Some(object) = skill.as_object() else {
            return false;
        };
        if object
            .keys()
            .any(|key| !matches!(key.as_str(), "id" | "name" | "text" | "mention"))
        {
            return false;
        }
        let (Some(id), Some(name), Some(content), Some(prompt_text)) = (
            skill["id"].as_str(),
            skill["name"].as_str(),
            skill["text"].as_str(),
            body["text"].as_str(),
        ) else {
            return false;
        };
        total = total.saturating_add(name.len() + content.len());
        valid_skill_id(id)
            && seen.insert(id)
            && total <= MAX_SKILL_CONTEXT_BYTES
            && skill
                .get("mention")
                .is_none_or(|mention| valid_mention(mention, prompt_text))
    })
}

pub(super) fn public_info(
    id: &str,
    session_id: &str,
    created: i64,
    body: &Value,
    delivery: Delivery,
) -> Result<Value, ApiError> {
    if body["id"] != id
        || body["type"] != "user"
        || body["time"]["created"] != created
        || !body["text"].is_string()
        || !valid_persisted_files(body)
        || !valid_persisted_skills(body)
        || !body["agents"].as_array().is_some_and(Vec::is_empty)
    {
        return Err(ApiError::unavailable_reason(
            "Existing message has no compatible prompt projection",
        ));
    }
    let mut payload = json!({ "text": body["text"] });
    if body["files"]
        .as_array()
        .is_some_and(|files| !files.is_empty())
    {
        payload["files"] = body["files"].clone();
    }
    if body["skills"]
        .as_array()
        .is_some_and(|skills| !skills.is_empty())
    {
        payload["skills"] = body["skills"].clone();
    }
    if let Some(metadata) = body.get("metadata") {
        if !metadata.is_object() {
            return Err(ApiError::unavailable_reason(
                "Existing message has no compatible prompt projection",
            ));
        }
        payload["metadata"] = metadata.clone();
    }
    Ok(json!({
        "id": id,
        "sessionID": session_id,
        "time": { "created": created },
        "type": "user",
        "payload": payload,
        "delivery": delivery
    }))
}

fn stored_retry(
    store: &SessionStore,
    session_id: &str,
    id: &str,
) -> Result<Option<Admission>, ApiError> {
    if store
        .message_id_owner(id)?
        .as_deref()
        .is_some_and(|owner| owner != session_id)
    {
        return Err(ApiError::from(super::StoreError::Conflict(id.to_owned())));
    }
    if let Some(item) = store
        .inbox(session_id)?
        .into_iter()
        .find(|item| item.id == id)
    {
        if item.kind != InboxKind::User {
            return Err(ApiError::from(super::StoreError::Conflict(id.to_owned())));
        }
        return Ok(Some(Admission::AlreadyPending(item)));
    }
    let message = store
        .messages(session_id)?
        .into_iter()
        .find(|message| message.id == id);
    match message {
        Some(message) if message.kind == "user" => Ok(Some(Admission::AlreadyDelivered(message))),
        Some(_) => Err(ApiError::from(super::StoreError::Conflict(id.to_owned()))),
        None => Ok(None),
    }
}

pub(super) fn core_session(
    store: &SessionStore,
    session_id: &str,
) -> Result<SessionInfo, ApiError> {
    let session = store
        .get_session(session_id)?
        .ok_or_else(|| ApiError::session_not_found(session_id.to_owned()))?;
    if !matches!(session.mode, SessionMode::Chat | SessionMode::Work) {
        return Err(ApiError::unavailable_reason(
            "Session has no classified core prompt contract",
        ));
    }
    Ok(session)
}

fn core_replay_or_error(
    state: &ServerState,
    session_id: &str,
    retry_id: Option<&str>,
    delivery: Delivery,
    resume: bool,
    error: ApiError,
) -> Result<Response, ApiError> {
    let Some(id) = retry_id else {
        return Err(error);
    };
    let original = {
        let store = lock_store(state)?;
        core_session(&store, session_id)?;
        stored_retry(&store, session_id, id)?
    };
    match original {
        Some(admission) => respond_admission(state, session_id, admission, resume, delivery),
        None => Err(error),
    }
}

/// Core prompt admission shares the legacy parser and durable part format, but
/// reads only core model state and requires an exact host work lease for work
/// sessions before materializing any input.
pub(super) async fn post_core(
    state: &ServerState,
    session_id: &str,
    request: Request<Body>,
) -> Result<Response, ApiError> {
    // Using a conversation checks its working folders (workspace::prune).
    #[cfg(feature = "coding")]
    crate::workspace::prune(state, session_id)?;
    let valid_content_type = request
        .headers()
        .get(header::CONTENT_TYPE)
        .and_then(|value| value.to_str().ok())
        .is_some_and(|value| {
            value
                .split(';')
                .next()
                .is_some_and(|mime| mime.trim() == "application/json")
        });
    if !valid_content_type {
        return Err(ApiError::invalid("Expected a JSON request body"));
    }
    let bytes = to_bytes(request.into_body(), MAX_PROMPT_BYTES)
        .await
        .map_err(|_| ApiError::invalid("Session prompt exceeds attachment budget"))?;
    let value: Value = serde_json::from_slice(&bytes)
        .map_err(|_| ApiError::invalid("Invalid JSON request body"))?;
    // The session's model and effort are checked against the gateway's current catalogue.
    state.refresh_cloud_models(super::CLOUD_MODEL_MAX_AGE).await;
    let retry_id = value["id"]
        .as_str()
        .filter(|id| id.starts_with("msg_"))
        .map(str::to_owned);
    let requested_delivery = parse_delivery(value.get("delivery"))?;
    let requested_resume = parse_resume(value.get("resume"))?;
    let has_file_uri = value["files"].as_array().is_some_and(|files| {
        files.iter().any(|file| {
            file["uri"]
                .as_str()
                .is_some_and(|uri| uri.starts_with("file://"))
        })
    });
    let skill_ids =
        match parse_skill_requests(value.get("skills"), value["text"].as_str().unwrap_or("")) {
            Ok(requests) => requests
                .into_iter()
                .map(|request| request.id)
                .collect::<Vec<_>>(),
            Err(error) => {
                return core_replay_or_error(
                    state,
                    session_id,
                    retry_id.as_deref(),
                    requested_delivery,
                    requested_resume,
                    error,
                )
            }
        };
    let (expected_model, config, session_snapshot, work_root) = {
        let store = lock_store(state)?;
        let session = core_session(&store, session_id)?;
        if session.mode == SessionMode::Chat && has_file_uri {
            return Err(ApiError::unavailable_reason(
                "Chat sessions cannot attach local files",
            ));
        }
        let selected_model = store.core_model_id(session_id)?;
        let config = state.model_for_core_selection(selected_model.as_deref());
        let work_root = if session.mode == SessionMode::Work {
            let root = PathBuf::from(&session.directory);
            let allowed = state
                .prompt_attachment_roots
                .as_ref()
                .is_some_and(|roots| roots(&session).iter().any(|candidate| candidate == &root));
            let lease_id = state
                .pre_session_work_grants
                .as_ref()
                .filter(|_| allowed)
                .and_then(|grants| grants.current_grant(&root))
                .ok_or_else(|| {
                    ApiError::unavailable_reason("Work directory lease is unavailable")
                })?;
            Some((root, lease_id))
        } else {
            None
        };
        (selected_model, config, session, work_root)
    };
    let _lease_permit: Option<WorkLeasePermit> = if let Some((root, lease_id)) = &work_root {
        Some(
            state
                .pre_session_work_grants
                .as_ref()
                .and_then(|grants| grants.acquire_exact(root, *lease_id))
                .ok_or_else(|| ApiError::unavailable_reason("Work directory lease changed"))?,
        )
    } else {
        None
    };
    let skill_snapshot = if skill_ids.is_empty() {
        None
    } else {
        let folderless = session_snapshot.mode == SessionMode::Chat;
        Some(
            match skill_catalog::resolve_prompt_skills(
                state,
                &session_snapshot,
                &skill_ids,
                folderless,
            ) {
                Ok(snapshot) => snapshot,
                Err(error) => {
                    return core_replay_or_error(
                        state,
                        session_id,
                        retry_id.as_deref(),
                        requested_delivery,
                        requested_resume,
                        error,
                    )
                }
            },
        )
    };
    let roots = if has_file_uri {
        let (root, _) = work_root.as_ref().expect("local files require work lease");
        vec![AttachmentRoot::open(root)?]
    } else {
        Vec::new()
    };
    let input = match parse_with_root(
        value,
        config.as_ref().map(|model| model.settings.protocol),
        has_file_uri.then_some(roots.as_slice()),
        skill_snapshot
            .as_ref()
            .map(|snapshot| snapshot.skills.as_slice()),
    ) {
        Ok(input) => input,
        Err(error) => {
            return core_replay_or_error(
                state,
                session_id,
                retry_id.as_deref(),
                requested_delivery,
                requested_resume,
                error,
            )
        }
    };
    if let Some(config) = &config {
        for file in &input.files {
            let mime = file.public["mime"].as_str().expect("validated media MIME");
            if !matches!(mime, "text/plain" | "application/x-directory")
                && !config.accepts_media_mime(mime)
            {
                return Err(ApiError::unavailable_reason(
                    "Selected model does not accept this attachment media type",
                ));
            }
        }
    }
    let media_bytes = input
        .files
        .iter()
        .filter(|file| file.public["source"]["type"] == "inline")
        .map(|file| file.public["data"].as_str().expect("validated data").len())
        .sum::<usize>();
    if bytes.len().saturating_sub(media_bytes) > MAX_NON_MEDIA_BYTES {
        return Err(ApiError::invalid(
            "Session prompt exceeds text and metadata budget",
        ));
    }
    let created = now_ms();
    let body = user_message_body(&input, created);
    #[cfg(test)]
    admission_race_test_hook::pause(session_id);
    let admission = {
        let mut store = lock_store(state)?;
        let session = core_session(&store, session_id)?;
        let current_model = store.core_model_id(session_id)?;
        let stale_root = work_root.as_ref().is_some_and(|(root, lease_id)| {
            session.directory != session_snapshot.directory
                || !state
                    .prompt_attachment_roots
                    .as_ref()
                    .is_some_and(|roots| roots(&session).iter().any(|candidate| candidate == root))
                || state
                    .pre_session_work_grants
                    .as_ref()
                    .and_then(|grants| grants.current_grant(root))
                    != Some(*lease_id)
        });
        let stale_skill = if let Some(snapshot) = &skill_snapshot {
            !snapshot.still_authorized(
                state,
                &store,
                &session,
                session.mode == SessionMode::Chat,
            )?
        } else {
            false
        };
        if session.mode != session_snapshot.mode
            || current_model != expected_model
            || stale_root
            || stale_skill
        {
            retry_id
                .as_deref()
                .map(|id| stored_retry(&store, session_id, id))
                .transpose()?
                .flatten()
                .ok_or_else(|| ApiError::from(super::StoreError::Busy(session_id.to_owned())))?
        } else {
            if input.resume && config.is_none() {
                return Err(ApiError::unavailable_reason(
                    "Session model has no executable runtime",
                ));
            }
            store.admit_inbox(AdmitInbox {
                id: input.id.clone(),
                session_id: session_id.to_owned(),
                kind: InboxKind::User,
                payload: body,
                delivery: input.delivery,
                now_ms: created,
            })?
        }
    };
    respond_admission_delivered(state, session_id, admission, input.resume, input.delivery).await
}

fn respond_admission(
    state: &ServerState,
    session_id: &str,
    admission: Admission,
    resume: bool,
    requested_delivery: Delivery,
) -> Result<Response, ApiError> {
    respond_admission_started(state, session_id, admission, resume, requested_delivery)
        .map(|(response, _)| response)
}

/// Answer a new prompt that started an idle session only once the run has
/// delivered it (or failed), at most two seconds. The host reads the
/// inbox right after this response; an input the idle run takes at once must
/// not appear there as pending.
async fn respond_admission_delivered(
    state: &ServerState,
    session_id: &str,
    admission: Admission,
    resume: bool,
    requested_delivery: Delivery,
) -> Result<Response, ApiError> {
    let (response, started) =
        respond_admission_started(state, session_id, admission, resume, requested_delivery)?;
    let Some(item_id) = started else {
        return Ok(response);
    };
    let mut events = state.events.subscribe();
    let pending = || {
        lock_store(state)
            .and_then(|store| store.inbox(session_id).map_err(Into::into))
            .is_ok_and(|items| items.iter().any(|item| item.id == item_id))
    };
    let wait = async {
        while pending() {
            match events.recv().await {
                Ok(event) => {
                    let data = &event["data"];
                    if data["sessionID"] != session_id {
                        continue;
                    }
                    let delivered = event["type"] == "session.inbox.delivered"
                        && data["inboxID"] == item_id.as_str();
                    let ended = matches!(
                        event["type"].as_str(),
                        Some("session.turn.failed" | "session.turn.finished")
                    );
                    if delivered || ended {
                        return;
                    }
                }
                Err(tokio::sync::broadcast::error::RecvError::Lagged(_)) => {}
                Err(_) => return,
            }
        }
    };
    let _ = tokio::time::timeout(Duration::from_secs(2), wait).await;
    Ok(response)
}

/// The response, and the item ID when this admission started a run for it.
fn respond_admission_started(
    state: &ServerState,
    session_id: &str,
    admission: Admission,
    resume: bool,
    requested_delivery: Delivery,
) -> Result<(Response, Option<String>), ApiError> {
    let newly_enqueued = matches!(&admission, Admission::Enqueued(_));
    let info = match admission {
        Admission::Enqueued(item) | Admission::AlreadyPending(item) => public_info(
            &item.id,
            &item.session_id,
            item.created_at_ms,
            &item.payload,
            item.delivery,
        )?,
        Admission::AlreadyDelivered(message) => public_info(
            &message.id,
            &message.session_id,
            message.created_at_ms,
            &message.body,
            requested_delivery,
        )?,
    };
    if newly_enqueued {
        state.publish(
            "session.inbox.enqueued",
            json!({
                "inboxID": info["id"],
                "sessionID": session_id,
                "item": {
                    "type": "user",
                    "payload": info["payload"],
                    "delivery": info["delivery"]
                }
            }),
        );
    }
    let mut started = None;
    if resume {
        match turn::schedule(state, session_id) {
            Ok(_) => {
                if newly_enqueued {
                    started = info["id"].as_str().map(str::to_owned);
                }
            }
            Err(error)
                if error.status == StatusCode::CONFLICT && error.tag == "SessionBusyError" =>
            {
                // The current runner may have already made its final inbox
                // check while still holding its in-process run claim. Retry
                // after that claim is released, but only while this exact
                // prompt remains pending.
                wake_pending_prompt(
                    state.clone(),
                    session_id.to_owned(),
                    info["id"]
                        .as_str()
                        .expect("validated message ID")
                        .to_owned(),
                );
            }
            Err(error) => return Err(error),
        }
    }
    Ok((Json(json!({ "data": info })).into_response(), started))
}

pub(super) fn wake_pending_prompt(state: ServerState, session_id: String, item_id: String) {
    tokio::spawn(async move {
        // Normal turns are bounded by the model runtime (120 seconds by
        // default). Give a stuck or timed-out worker room to release its
        // claim, without leaving an unbounded polling task behind.
        let deadline = Instant::now() + Duration::from_secs(180);
        loop {
            tokio::time::sleep(Duration::from_millis(50)).await;
            let pending = match lock_store(&state)
                .and_then(|store| store.inbox(&session_id).map_err(Into::into))
            {
                Ok(items) => items.iter().any(|item| item.id == item_id),
                Err(error) => {
                    state.publish(
                        "session.turn.failed",
                        json!({"sessionID":session_id,"message":error.message}),
                    );
                    return;
                }
            };
            if !pending {
                return;
            }
            match turn::schedule(&state, &session_id) {
                Ok(_) => return,
                Err(error)
                    if error.status == StatusCode::CONFLICT && error.tag == "SessionBusyError" => {}
                Err(error) => {
                    state.publish(
                        "session.turn.failed",
                        json!({"sessionID":session_id,"message":error.message}),
                    );
                    return;
                }
            }
            if Instant::now() >= deadline {
                state.publish(
                    "session.turn.failed",
                    json!({"sessionID":session_id,"message":"prompt remains pending; retry the turn route"}),
                );
                return;
            }
        }
    });
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::ModelRuntimeConfig;
    use linden_model_adapter::ModelSettings;
    use linden_protocol::TextProtocol;
    use linden_session_store::CreateSession;

    #[test]
    fn inline_video_is_read_for_every_protocol_once_a_model_is_selected() {
        let uri = format!(
            "data:video/mp4;base64,{}",
            base64::engine::general_purpose::STANDARD.encode(b"0000ftypmp42fixture")
        );
        let input = json!({"text":"","files":[{"uri":uri,"name":"clip.mp4"}]});
        for protocol in [
            TextProtocol::ChatCompletions,
            TextProtocol::Responses,
            TextProtocol::Messages,
        ] {
            assert!(parse(input.clone(), Some(protocol)).is_ok());
        }
        assert_eq!(
            parse(input, None).err().unwrap().status,
            StatusCode::SERVICE_UNAVAILABLE
        );
    }

    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn core_media_prompt_rechecks_selected_model_before_admission() {
        let temp = tempfile::tempdir().unwrap();
        let mut store = SessionStore::in_memory().unwrap();
        store
            .create_core_session(
                CreateSession {
                    id: "ses_core_model_race".into(),
                    parent_id: None,
                    directory: Some(temp.path().to_string_lossy().into_owned()),
                    title: None,
                    permissions: None,
                    metadata: None,
                    now_ms: 1,
                },
                Some((
                    &linden_session_store::SessionWorkspace::default(),
                    &serde_json::json!([]),
                )),
            )
            .unwrap();
        let runtime = |id: &str, modalities: &[&str]| {
            ModelRuntimeConfig::new(
                "http://127.0.0.1:0",
                "fake-only-token",
                ModelSettings {
                    protocol: TextProtocol::ChatCompletions,
                    model_id: id.into(),
                    system: Vec::new(),
                    tools: Vec::new(),
                    max_output_tokens: Some(64),
                },
            )
            .unwrap()
            .with_input_modalities(modalities.iter().map(|item| (*item).into()).collect())
            .unwrap()
        };
        let state = ServerState::new(store, "fixture-only".into(), "http://127.0.0.1:0".into())
            .unwrap()
            .with_model_catalog(
                "fixture-vision",
                std::collections::BTreeMap::from([
                    (
                        "fixture-vision".into(),
                        runtime("fixture-vision", &["text", "image"]),
                    ),
                    ("fixture-text".into(), runtime("fixture-text", &["text"])),
                ]),
            )
            .unwrap();
        let image = format!(
            "data:image/png;base64,{}",
            base64::engine::general_purpose::STANDARD.encode([137, 80, 78, 71, 13, 10, 26, 10])
        );
        let (reached, resume, guard) = admission_race_test_hook::install("ses_core_model_race");
        let worker_state = state.clone();
        let request = Request::builder()
            .header("content-type", "application/json")
            .body(Body::from(
                json!({
                    "id":"msg_core_model_race","text":"inspect",
                    "files":[{"uri":image,"name":"fixture.png"}],
                    "resume":false
                })
                .to_string(),
            ))
            .unwrap();
        let pending =
            tokio::spawn(
                async move { post_core(&worker_state, "ses_core_model_race", request).await },
            );
        tokio::task::spawn_blocking(move || reached.recv_timeout(Duration::from_secs(3)))
            .await
            .unwrap()
            .expect("core prompt reached parsed-before-admission boundary");
        lock_store(&state)
            .unwrap()
            .switch_core_model_when_idle("ses_core_model_race", "fixture-text", now_ms())
            .unwrap();
        resume.send(()).unwrap();
        let error = pending
            .await
            .unwrap()
            .expect_err("old-model media rejected");
        assert_eq!(error.status, StatusCode::CONFLICT);
        assert!(lock_store(&state)
            .unwrap()
            .inbox("ses_core_model_race")
            .unwrap()
            .is_empty());
        drop(guard);
    }

    #[cfg(unix)]
    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn core_local_prompt_rejects_revoked_work_lease_before_admission() {
        use crate::PreSessionWorkGrants;
        use std::sync::mpsc;

        let temp = tempfile::tempdir().unwrap();
        let work = temp.path().join("work");
        std::fs::create_dir(&work).unwrap();
        let attachment = work.join("note.txt");
        std::fs::write(&attachment, "synthetic note").unwrap();
        let mut store = SessionStore::in_memory().unwrap();
        store
            .create_core_session(
                CreateSession {
                    id: "ses_core_lease_race".into(),
                    parent_id: None,
                    directory: Some(work.to_string_lossy().into_owned()),
                    title: None,
                    permissions: None,
                    metadata: None,
                    now_ms: 1,
                },
                Some((
                    &linden_session_store::SessionWorkspace {
                        folders: vec![work.to_string_lossy().into_owned()],
                        ..Default::default()
                    },
                    &serde_json::json!([]),
                )),
            )
            .unwrap();
        let grants = PreSessionWorkGrants::default();
        let grant = grants.grant(&work).unwrap();
        let callback_root = work.clone();
        let state = ServerState::new(store, "fixture-only".into(), "http://127.0.0.1:0".into())
            .unwrap()
            .with_pre_session_work_grants(grants.clone())
            .with_prompt_attachment_roots(move |_| vec![callback_root.clone()])
            .with_model(
                ModelRuntimeConfig::new(
                    "http://127.0.0.1:0",
                    "fake-only-token",
                    ModelSettings {
                        protocol: TextProtocol::ChatCompletions,
                        model_id: "fixture-model".into(),
                        system: Vec::new(),
                        tools: Vec::new(),
                        max_output_tokens: Some(64),
                    },
                )
                .unwrap(),
            );
        let (reached, resume, guard) = admission_race_test_hook::install("ses_core_lease_race");
        let worker_state = state.clone();
        let request = Request::builder()
            .header("content-type", "application/json")
            .body(Body::from(
                json!({
                    "id":"msg_core_lease_race","text":"read",
                    "files":[{"uri":format!("file://{}", attachment.display())}],
                    "resume":false
                })
                .to_string(),
            ))
            .unwrap();
        let pending =
            tokio::spawn(
                async move { post_core(&worker_state, "ses_core_lease_race", request).await },
            );
        tokio::task::spawn_blocking(move || reached.recv_timeout(Duration::from_secs(3)))
            .await
            .unwrap()
            .expect("core local prompt reached parsed-before-admission boundary");
        let (revoked_tx, revoked_rx) = mpsc::channel();
        let revoker = std::thread::spawn(move || {
            drop(grant);
            revoked_tx.send(()).unwrap();
        });
        for _ in 0..100 {
            if grants.current_grant(&work).is_none() {
                break;
            }
            tokio::time::sleep(Duration::from_millis(10)).await;
        }
        assert_eq!(grants.current_grant(&work), None);
        assert!(revoked_rx.recv_timeout(Duration::from_millis(25)).is_err());
        resume.send(()).unwrap();
        let error = pending.await.unwrap().expect_err("revoked lease rejected");
        assert_eq!(error.status, StatusCode::CONFLICT);
        revoker.join().unwrap();
        revoked_rx.recv().unwrap();
        assert!(lock_store(&state)
            .unwrap()
            .inbox("ses_core_lease_race")
            .unwrap()
            .is_empty());
        drop(guard);
    }
}

#[cfg(test)]
mod media_mime_tests {
    use super::*;
    use std::io::Cursor;

    fn attached(mime: &str, bytes: &[u8]) -> Result<InlineFile, ApiError> {
        let encoded = base64::engine::general_purpose::STANDARD.encode(bytes);
        parse_file(&json!({"uri": format!("data:{mime};base64,{encoded}")}))
    }

    #[test]
    fn bmff_and_webm_headers_select_the_declared_video_or_avif_type() {
        for (brand, mime, kind) in [
            (b"isom".as_slice(), "video/mp4", "video"),
            (b"qt  ".as_slice(), "video/quicktime", "video"),
            (b"avif".as_slice(), "image/avif", "image"),
            (b"avis".as_slice(), "image/avif", "image"),
        ] {
            let mut bytes = b"0000ftyp".to_vec();
            bytes.extend_from_slice(brand);
            bytes.extend_from_slice(b"fixture");
            let file = attached(mime, &bytes).unwrap();
            assert_eq!(file.part["kind"], kind);
            assert_eq!(file.public["mime"], mime);
            let wrong_mime = if mime == "video/mp4" {
                "image/avif"
            } else {
                "video/mp4"
            };
            assert_eq!(
                attached(wrong_mime, &bytes).err().unwrap().status,
                StatusCode::BAD_REQUEST
            );
        }
        let webm = [0x1a, 0x45, 0xdf, 0xa3, 0x00];
        let file = attached("video/webm", &webm).unwrap();
        assert_eq!(file.part["kind"], "video");
    }

    fn zip_fixture(entry: &str) -> Vec<u8> {
        zip_fixture_with_types(entry, true)
    }

    fn zip_fixture_with_types(entry: &str, include_types: bool) -> Vec<u8> {
        use std::io::Write;
        let mut writer = zip::ZipWriter::new(Cursor::new(Vec::new()));
        let options = zip::write::SimpleFileOptions::default()
            .compression_method(zip::CompressionMethod::Stored);
        if include_types {
            let mime = if entry.starts_with("word/") {
                "application/vnd.openxmlformats-officedocument.wordprocessingml.document.main+xml"
            } else if entry.starts_with("xl/") {
                "application/vnd.openxmlformats-officedocument.spreadsheetml.sheet.main+xml"
            } else if entry.starts_with("ppt/") {
                "application/vnd.openxmlformats-officedocument.presentationml.presentation.main+xml"
            } else {
                "text/plain"
            };
            writer.start_file("[Content_Types].xml", options).unwrap();
            writer
                .write_all(
                    format!(
                        "<Types><Override PartName=\"/{entry}\" ContentType=\"{mime}\"/></Types>"
                    )
                    .as_bytes(),
                )
                .unwrap();
        }
        writer.start_file(entry, options).unwrap();
        let root = if entry.starts_with("word/") {
            "document"
        } else if entry.starts_with("xl/") {
            "workbook"
        } else if entry.starts_with("ppt/") {
            "presentation"
        } else {
            "fixture"
        };
        writer.write_all(format!("<{root}/>").as_bytes()).unwrap();
        writer.finish().unwrap().into_inner()
    }

    #[test]
    fn openxml_requires_readable_zip_matching_declared_type_and_expected_part() {
        for (suffix, name, entry) in [
            (
                "wordprocessingml.document",
                "report.docx",
                "word/document.xml",
            ),
            ("spreadsheetml.sheet", "table.xlsx", "xl/workbook.xml"),
            (
                "presentationml.presentation",
                "slides.pptx",
                "ppt/presentation.xml",
            ),
        ] {
            let mime = format!("application/vnd.openxmlformats-officedocument.{suffix}");
            let archive = zip_fixture(entry);
            let encoded = base64::engine::general_purpose::STANDARD.encode(&archive);
            let file =
                parse_file(&json!({"uri":format!("data:{mime};base64,{encoded}"),"name":name}))
                    .unwrap();
            assert_eq!(file.part["kind"], "document");
            assert_eq!(file.part["filename"], name);
            assert_eq!(file.part["mime_type"], mime);
            assert_eq!(file.public["mime"], mime);
            assert_eq!(
                attached(&mime, b"PK\x03\x04\x00").err().unwrap().status,
                StatusCode::BAD_REQUEST
            );
            assert_eq!(
                attached(&mime, &zip_fixture("notes.txt"))
                    .err()
                    .unwrap()
                    .status,
                StatusCode::BAD_REQUEST
            );
            assert_eq!(
                attached(&mime, b"plain text").err().unwrap().status,
                StatusCode::BAD_REQUEST
            );
            assert_eq!(attached(&mime, &archive).unwrap().part["kind"], "document");
        }
        let docx = zip_fixture("word/document.xml");
        assert_eq!(
            attached(
                "application/vnd.openxmlformats-officedocument.wordprocessingml.document",
                &zip_fixture_with_types("word/document.xml", false)
            )
            .err()
            .unwrap()
            .status,
            StatusCode::BAD_REQUEST
        );
        assert_eq!(
            attached(
                "application/vnd.openxmlformats-officedocument.spreadsheetml.sheet",
                &docx
            )
            .err()
            .unwrap()
            .status,
            StatusCode::BAD_REQUEST
        );
        assert_eq!(
            attached("application/zip", &docx).err().unwrap().status,
            StatusCode::SERVICE_UNAVAILABLE
        );
    }

    #[cfg(unix)]
    #[test]
    fn audio_files_are_detected_and_checked_by_content() {
        let m4a = [&[0, 0, 0, 24][..], b"ftypM4A ", &[0; 12]].concat();
        let wav = [&b"RIFF"[..], &[0; 4], b"WAVEfmt "].concat();
        for (bytes, mime) in [
            (&b"ID3\x04\x00"[..], "audio/mpeg"),
            (&[0xFF, 0xFB, 0x90, 0x00][..], "audio/mpeg"),
            (&[0xFF, 0xF1, 0x50, 0x80][..], "audio/aac"),
            (&b"OggS\x00\x02"[..], "audio/ogg"),
            (&b"fLaC\x00\x00"[..], "audio/flac"),
            (&wav[..], "audio/wav"),
            (&m4a[..], "audio/mp4"),
        ] {
            assert_eq!(sniff_file_mime(bytes), Some(mime), "{mime}");
            assert_eq!(media_kind(mime, bytes).unwrap(), "audio");
        }
        assert!(media_kind("audio/aac", &[0xFF, 0xFB, 0x90, 0x00]).is_err());
    }

    #[test]
    fn work_folder_office_files_are_detected_by_validated_content() {
        let temp = tempfile::tempdir().unwrap();
        let roots = [AttachmentRoot::open(temp.path()).unwrap()];
        for (entry, filename, mime) in [
            (
                "word/document.xml",
                "report.docx",
                "application/vnd.openxmlformats-officedocument.wordprocessingml.document",
            ),
            (
                "xl/workbook.xml",
                "table.xlsx",
                "application/vnd.openxmlformats-officedocument.spreadsheetml.sheet",
            ),
            (
                "ppt/presentation.xml",
                "slides.pptx",
                "application/vnd.openxmlformats-officedocument.presentationml.presentation",
            ),
        ] {
            let bytes = zip_fixture(entry);
            let path = temp.path().join(filename);
            std::fs::write(&path, &bytes).unwrap();
            let uri = Url::from_file_path(&path).unwrap().to_string();
            assert_eq!(sniff_file_mime(&bytes), Some(mime));
            let file = parse_file_with_root(&json!({"uri": uri}), Some(&roots)).unwrap();
            assert_eq!(file.public["mime"], mime);
            assert_eq!(file.public["source"], json!({"type":"uri","uri":uri}));
            assert_eq!(file.part["kind"], "document");
            assert_eq!(file.part["mime_type"], mime);
            assert_eq!(file.part["filename"], filename);
            assert_eq!(file.byte_count, bytes.len());
            assert_eq!(
                file.part["location"],
                format!(
                    "data:{mime};base64,{}",
                    base64::engine::general_purpose::STANDARD.encode(&bytes)
                )
            );
        }
    }

    #[cfg(unix)]
    #[test]
    fn work_folder_office_files_reject_invalid_ambiguous_and_unauthorized_archives() {
        use std::io::Write;

        let temp = tempfile::tempdir().unwrap();
        let allowed = temp.path().join("allowed");
        std::fs::create_dir(&allowed).unwrap();
        let roots = [AttachmentRoot::open(&allowed).unwrap()];
        let invalid = [
            b"PK\x03\x04\x00".to_vec(),
            zip_fixture("notes.txt"),
            zip_fixture_with_types("word/document.xml", false),
        ];
        for (index, bytes) in invalid.iter().enumerate() {
            assert_eq!(sniff_file_mime(bytes), None);
            let path = allowed.join(format!("invalid-{index}.docx"));
            std::fs::write(&path, bytes).unwrap();
            let uri = Url::from_file_path(&path).unwrap().to_string();
            assert_eq!(
                parse_file_with_root(&json!({"uri": uri}), Some(&roots))
                    .err()
                    .unwrap()
                    .status,
                StatusCode::SERVICE_UNAVAILABLE
            );
        }

        let docx = "application/vnd.openxmlformats-officedocument.wordprocessingml.document";
        let xlsx = "application/vnd.openxmlformats-officedocument.spreadsheetml.sheet";
        let mut writer = zip::ZipWriter::new(Cursor::new(Vec::new()));
        let options = zip::write::SimpleFileOptions::default()
            .compression_method(zip::CompressionMethod::Stored);
        writer.start_file("[Content_Types].xml", options).unwrap();
        writer.write_all(format!(
            "<Types><Override PartName=\"/word/document.xml\" ContentType=\"{docx}.main+xml\"/><Override PartName=\"/xl/workbook.xml\" ContentType=\"{xlsx}.main+xml\"/></Types>"
        ).as_bytes()).unwrap();
        writer.start_file("word/document.xml", options).unwrap();
        writer.write_all(b"<document/>").unwrap();
        writer.start_file("xl/workbook.xml", options).unwrap();
        writer.write_all(b"<workbook/>").unwrap();
        let ambiguous = writer.finish().unwrap().into_inner();
        assert!(valid_office_archive(docx, &ambiguous));
        assert!(valid_office_archive(xlsx, &ambiguous));
        assert_eq!(sniff_file_mime(&ambiguous), None);
        let ambiguous_path = allowed.join("ambiguous.docx");
        std::fs::write(&ambiguous_path, ambiguous).unwrap();
        let uri = Url::from_file_path(&ambiguous_path).unwrap().to_string();
        assert_eq!(
            parse_file_with_root(&json!({"uri": uri}), Some(&roots))
                .err()
                .unwrap()
                .status,
            StatusCode::SERVICE_UNAVAILABLE
        );

        let outside = temp.path().join("outside.docx");
        std::fs::write(&outside, zip_fixture("word/document.xml")).unwrap();
        let uri = Url::from_file_path(&outside).unwrap().to_string();
        assert_eq!(
            parse_file_with_root(&json!({"uri": uri}), Some(&roots))
                .err()
                .unwrap()
                .status,
            StatusCode::SERVICE_UNAVAILABLE
        );
    }
}
