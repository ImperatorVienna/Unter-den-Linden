//! Bounded file reads authorized by the host's current folder lease.

// Location checks are shared; the file list and read routes are coding features.
#[cfg(all(unix, feature = "coding"))]
use crate::prompt_api::open_nofollow_directory;
#[cfg(feature = "coding")]
use crate::work::folder_access::{self, Access};
#[cfg(feature = "coding")]
use crate::{pre_session::WorkLeasePermit, prompt_api::AttachmentRoot, Body, Response};
#[cfg(feature = "coding")]
use crate::{ApiError, ServerState};
#[cfg(feature = "coding")]
use axum::extract::{rejection::QueryRejection, Path as UrlPath, Query, State};
#[cfg(feature = "coding")]
use axum::http::{header, HeaderMap, StatusCode};
#[cfg(feature = "coding")]
use axum::Json;
#[cfg(feature = "coding")]
use serde::Deserialize;
#[cfg(all(unix, feature = "coding"))]
use serde_json::json;
#[cfg(feature = "coding")]
use serde_json::Value;
#[cfg(feature = "coding")]
use sha1::{Digest, Sha1};
#[cfg(feature = "coding")]
use std::io::Read;
#[cfg(feature = "coding")]
use std::path::Component;
#[cfg(feature = "coding")]
use std::path::{Path, PathBuf};
#[cfg(feature = "coding")]
use std::time::SystemTime;

#[cfg(feature = "coding")]
const MAX_READ_BYTES: u64 = 20 * 1024 * 1024;
#[cfg(unix)]
#[cfg(feature = "coding")]
const MAX_LIST_ENTRIES: usize = 4096;

#[derive(Deserialize)]
#[cfg(feature = "coding")]
pub(crate) struct ReadQuery {
    #[serde(rename = "location[directory]", alias = "directory")]
    directory: Option<String>,
}

#[cfg(feature = "coding")]
fn valid_path(input: &str) -> bool {
    !input.is_empty()
        && !input.contains(['\\', '\0'])
        && input
            .trim_start_matches('/')
            .split('/')
            .all(|part| !part.is_empty() && part != "." && part != "..")
}

#[cfg(feature = "coding")]
fn target_path(raw: &str, directory: &str, roots: &[PathBuf]) -> Result<PathBuf, ApiError> {
    if !valid_path(raw) {
        return Err(ApiError::invalid("Invalid file read path"));
    }
    // Axum's wildcard extractor may strip the leading slash. Prefer the
    // absolute interpretation if it is itself inside an authorized root.
    let absolute = PathBuf::from(format!("/{raw}"));
    if roots.iter().any(|root| absolute.starts_with(root)) {
        return Ok(absolute);
    }
    let relative = raw.trim_start_matches('/');
    let candidate = Path::new(directory).join(relative);
    if roots.iter().any(|root| candidate.starts_with(root)) {
        return Ok(candidate);
    }
    Err(ApiError::unavailable_reason(
        "File read path is not authorized",
    ))
}

#[cfg(feature = "coding")]
pub(crate) fn selected_root<'a>(target: &Path, roots: &'a [PathBuf]) -> Result<&'a Path, ApiError> {
    roots
        .iter()
        .filter(|root| target.starts_with(root))
        .max_by_key(|root| root.components().count())
        .map(PathBuf::as_path)
        .ok_or_else(|| ApiError::unavailable_reason("File read path is not authorized"))
}

#[cfg(feature = "coding")]
fn response_with_bytes(
    status: StatusCode,
    bytes: Vec<u8>,
    etag: &str,
    modified: Option<SystemTime>,
    mime: &str,
    range: Option<(usize, usize, usize)>,
) -> Result<Response, ApiError> {
    let mut builder = Response::builder()
        .status(status)
        .header(header::ETAG, etag)
        .header(header::ACCEPT_RANGES, "bytes")
        .header(header::CONTENT_TYPE, mime)
        .header(header::CONTENT_LENGTH, bytes.len().to_string());
    if let Some(modified) = modified {
        builder = builder.header(header::LAST_MODIFIED, httpdate::fmt_http_date(modified));
    }
    if let Some((start, end, total)) = range {
        builder = builder.header(
            header::CONTENT_RANGE,
            format!("bytes {start}-{end}/{total}"),
        );
    }
    builder
        .body(Body::from(bytes))
        .map_err(|_| ApiError::unavailable_reason("File read response is unavailable"))
}

#[cfg(feature = "coding")]
fn conditional_not_modified(headers: &HeaderMap, etag: &str, modified: Option<SystemTime>) -> bool {
    if let Some(value) = headers.get(header::IF_NONE_MATCH) {
        return value.to_str().is_ok_and(|value| {
            value.split(',').any(|candidate| {
                let candidate = candidate.trim();
                candidate == "*" || candidate.trim_start_matches("W/") == etag
            })
        });
    }
    headers
        .get(header::IF_MODIFIED_SINCE)
        .and_then(|value| value.to_str().ok())
        .and_then(|value| httpdate::parse_http_date(value).ok())
        .zip(modified)
        .is_some_and(|(since, modified)| {
            modified
                .duration_since(since)
                .map_or(true, |elapsed| elapsed.as_secs() == 0)
        })
}

#[cfg(feature = "coding")]
fn if_range_matches(headers: &HeaderMap, etag: &str, modified: Option<SystemTime>) -> bool {
    let Some(value) = headers.get(header::IF_RANGE) else {
        return true;
    };
    let Ok(value) = value.to_str() else {
        return false;
    };
    if value.starts_with('"') || value.starts_with("W/") {
        return value == etag;
    }
    let Ok(date) = httpdate::parse_http_date(value) else {
        return false;
    };
    modified.is_some_and(|modified| {
        modified
            .duration_since(date)
            .map_or(true, |elapsed| elapsed.as_secs() == 0)
    })
}

#[cfg(feature = "coding")]
fn single_range(input: &str, total: usize) -> Option<(usize, usize)> {
    let value = input.strip_prefix("bytes=")?;
    if value.contains(',') {
        return None;
    }
    let (begin, end) = value.split_once('-')?;
    if total == 0 {
        return None;
    }
    if begin.is_empty() {
        let count = end.parse::<usize>().ok().filter(|count| *count > 0)?;
        return Some((total.saturating_sub(count), total - 1));
    }
    let begin = begin.parse::<usize>().ok().filter(|begin| *begin < total)?;
    let end = if end.is_empty() {
        total - 1
    } else {
        end.parse::<usize>().ok()?.min(total - 1)
    };
    (begin <= end).then_some((begin, end))
}

#[cfg(feature = "coding")]
pub(crate) fn authorized_roots(
    state: &ServerState,
    directory: &str,
    _access: Access,
) -> Result<Vec<PathBuf>, ApiError> {
    Ok(vec![
        folder_access::leased_root(state, Path::new(directory))?.0,
    ])
}

// Pin the exact host lease through the final authority check and response.
#[cfg(feature = "coding")]
fn acquire_work_root_lease(
    state: &ServerState,
    root: &Path,
) -> Result<Option<WorkLeasePermit>, ApiError> {
    let Some(grants) = state.pre_session_work_grants.as_ref() else {
        return Ok(None);
    };
    let id = grants
        .current_grant(root)
        .ok_or_else(|| ApiError::unavailable_reason("File root authority changed"))?;
    grants
        .acquire_exact(root, id)
        .map(Some)
        .ok_or_else(|| ApiError::unavailable_reason("File root authority changed"))
}

#[cfg(feature = "coding")]
pub(crate) fn valid_location(directory: &str) -> bool {
    Path::new(directory).is_absolute()
        && !directory.contains(['\\', '\0'])
        && !Path::new(directory)
            .components()
            .any(|part| matches!(part, Component::CurDir | Component::ParentDir))
}

#[cfg(feature = "coding")]
pub(crate) async fn read(
    State(state): State<ServerState>,
    access: Access,
    UrlPath(raw): UrlPath<String>,
    query: Result<Query<ReadQuery>, QueryRejection>,
    headers: HeaderMap,
) -> Result<Response, ApiError> {
    let Query(query) = query.map_err(|_| ApiError::invalid("Invalid file read query"))?;
    let directory = query
        .directory
        .ok_or_else(|| ApiError::invalid("Missing file read location"))?;
    if !valid_location(&directory) {
        return Err(ApiError::invalid("Invalid file read location"));
    }
    let roots = authorized_roots(&state, &directory, access)?;
    let target = target_path(&raw, &directory, &roots)?;
    let root = selected_root(&target, &roots)?;
    let _lease_permit = acquire_work_root_lease(&state, root)?;
    let relative = target
        .strip_prefix(root)
        .map_err(|_| ApiError::invalid("Invalid file read path"))?;
    let pinned = AttachmentRoot::open(root)?;
    let mut file = pinned.open_relative_file(relative)?;
    let metadata = file
        .metadata()
        .map_err(|_| ApiError::unavailable_reason("File read metadata is unavailable"))?;
    if metadata.len() > MAX_READ_BYTES {
        return Err(ApiError::unavailable_reason("File exceeds read budget"));
    }
    let mut bytes = Vec::new();
    file.by_ref()
        .take(MAX_READ_BYTES + 1)
        .read_to_end(&mut bytes)
        .map_err(|_| ApiError::unavailable_reason("File read failed"))?;
    let after = file
        .metadata()
        .map_err(|_| ApiError::unavailable_reason("File read metadata is unavailable"))?;
    // A same-size rewrite while we read can otherwise return a mixed body or
    // stale Last-Modified/304. Reject it before applying conditional headers.
    let modified_before = metadata
        .modified()
        .map_err(|_| ApiError::unavailable_reason("File read metadata is unavailable"))?;
    let modified_after = after
        .modified()
        .map_err(|_| ApiError::unavailable_reason("File read metadata is unavailable"))?;
    if bytes.len() as u64 > MAX_READ_BYTES
        || bytes.len() as u64 != metadata.len()
        || metadata.len() != after.len()
        || modified_before != modified_after
    {
        return Err(ApiError::unavailable_reason(
            "File changed or exceeds read budget",
        ));
    }
    // Authority is evaluated again after I/O: a moved session or revoked
    // extra root must not receive a stale successful response.
    if authorized_roots(&state, &directory, access)? != roots {
        return Err(ApiError::unavailable_reason("File read authority changed"));
    }
    let etag = format!("\"{:x}\"", Sha1::digest(&bytes));
    let modified = Some(modified_after.into_std());
    let mime = crate::prompt_api::sniff_file_mime(&bytes).unwrap_or("application/octet-stream");
    if conditional_not_modified(&headers, &etag, modified) {
        return response_with_bytes(
            StatusCode::NOT_MODIFIED,
            Vec::new(),
            &etag,
            modified,
            mime,
            None,
        );
    }
    if if_range_matches(&headers, &etag, modified) {
        if let Some(value) = headers.get(header::RANGE) {
            let parsed = value
                .to_str()
                .ok()
                .and_then(|value| single_range(value, bytes.len()));
            let Some((start, end)) = parsed else {
                return Response::builder()
                    .status(StatusCode::RANGE_NOT_SATISFIABLE)
                    .header(header::CONTENT_RANGE, format!("bytes */{}", bytes.len()))
                    .header(header::ACCEPT_RANGES, "bytes")
                    .body(Body::empty())
                    .map_err(|_| {
                        ApiError::unavailable_reason("File read response is unavailable")
                    });
            };
            let total = bytes.len();
            return response_with_bytes(
                StatusCode::PARTIAL_CONTENT,
                bytes[start..=end].to_vec(),
                &etag,
                modified,
                mime,
                Some((start, end, total)),
            );
        }
    }
    response_with_bytes(StatusCode::OK, bytes, &etag, modified, mime, None)
}

/// Old fs.list wire shape, constrained to current trusted work-session roots.
/// The old server also listed parents and siblings; those are intentionally
/// unavailable unless the host supplied them as explicit roots.
#[derive(Deserialize)]
#[cfg(feature = "coding")]
pub(crate) struct ListQuery {
    #[serde(rename = "location[directory]", alias = "directory")]
    directory: Option<String>,
    path: Option<String>,
}

#[cfg(unix)]
#[cfg(feature = "coding")]
fn list_target(path: Option<&str>, directory: &str) -> Result<PathBuf, ApiError> {
    let Some(raw) = path else {
        return Ok(PathBuf::from(directory));
    };
    if raw.is_empty()
        || raw.contains(['\\', '\0'])
        || raw.split('/').any(|part| part == "." || part == "..")
    {
        return Err(ApiError::invalid("Invalid directory list path"));
    }
    let requested = Path::new(raw);
    Ok(if requested.is_absolute() {
        requested.to_path_buf()
    } else {
        Path::new(directory).join(requested)
    })
}

#[cfg(unix)]
#[cfg(feature = "coding")]
fn open_list_directory(root: &Path, target: &Path) -> Result<cap_std::fs::Dir, ApiError> {
    let relative = target
        .strip_prefix(root)
        .map_err(|_| ApiError::unavailable_reason("Directory list path is not authorized"))?;
    let mut directory = AttachmentRoot::open(root)?.into_directory();
    for component in relative.components() {
        let Component::Normal(name) = component else {
            return Err(ApiError::invalid("Invalid directory list path"));
        };
        directory = open_nofollow_directory(&directory, name)?;
    }
    Ok(directory)
}

#[cfg(unix)]
#[cfg(feature = "coding")]
fn list_directory_identity(directory: &cap_std::fs::Dir) -> Result<(u64, u64), ApiError> {
    use std::os::unix::fs::MetadataExt;
    let metadata = directory
        .try_clone()
        .map_err(|_| ApiError::unavailable_reason("Directory list handle is unavailable"))?
        .into_std_file()
        .metadata()
        .map_err(|_| ApiError::unavailable_reason("Directory list identity is unavailable"))?;
    Ok((metadata.dev(), metadata.ino()))
}

#[cfg(unix)]
#[cfg(feature = "coding")]
fn relative_list_path(location: &Path, entry: &Path) -> Result<String, ApiError> {
    let location = location.components().collect::<Vec<_>>();
    let entry = entry.components().collect::<Vec<_>>();
    let common = location
        .iter()
        .zip(entry.iter())
        .take_while(|(left, right)| left == right)
        .count();
    let mut relative = PathBuf::new();
    for _ in common..location.len() {
        relative.push("..");
    }
    for component in &entry[common..] {
        relative.push(component.as_os_str());
    }
    relative
        .to_str()
        .map(str::to_owned)
        .ok_or_else(|| ApiError::unavailable_reason("Directory list name is not UTF-8"))
}

#[cfg(feature = "coding")]
pub(crate) async fn list(
    State(state): State<ServerState>,
    access: Access,
    query: Result<Query<ListQuery>, QueryRejection>,
) -> Result<Json<Value>, ApiError> {
    let Query(query) = query.map_err(|_| ApiError::invalid("Invalid directory list query"))?;
    let directory = query
        .directory
        .ok_or_else(|| ApiError::invalid("Missing directory list location"))?;
    if !valid_location(&directory) {
        return Err(ApiError::invalid("Invalid directory list location"));
    }
    #[cfg(not(unix))]
    {
        let _ = (state, access);
        return Err(ApiError::unavailable_reason(
            "Directory list requires no-follow directory handles",
        ));
    }
    #[cfg(unix)]
    {
        let roots = authorized_roots(&state, &directory, access)?;
        let target = list_target(query.path.as_deref(), &directory)?;
        let root = selected_root(&target, &roots)?;
        let _lease_permit = acquire_work_root_lease(&state, root)?;
        let pinned = open_list_directory(root, &target)?;
        let identity = list_directory_identity(&pinned)?;
        let mut entries = Vec::new();
        let listing = pinned
            .entries()
            .map_err(|_| ApiError::unavailable_reason("Directory list failed"))?;
        for (index, entry) in listing.enumerate() {
            // Bound the raw scan, including links and special files we skip.
            if index >= MAX_LIST_ENTRIES {
                return Err(ApiError::unavailable_reason(
                    "Directory list entry limit exceeded",
                ));
            }
            let entry = entry.map_err(|_| ApiError::unavailable_reason("Directory list failed"))?;
            let kind = entry
                .file_type()
                .map_err(|_| ApiError::unavailable_reason("Directory list failed"))?;
            let kind = if kind.is_file() {
                "file"
            } else if kind.is_dir() {
                "directory"
            } else {
                // The old protocol cannot express links or special files.
                continue;
            };
            let full = target.join(entry.file_name());
            entries.push(json!({
                "path": relative_list_path(Path::new(&directory), &full)?,
                "type": kind,
            }));
        }
        entries.sort_by(|left, right| left["path"].as_str().cmp(&right["path"].as_str()));
        if authorized_roots(&state, &directory, access)? != roots
            || list_directory_identity(&open_list_directory(root, &target)?)? != identity
        {
            return Err(ApiError::unavailable_reason(
                "Directory list authority changed",
            ));
        }
        Ok(Json(
            json!({"location": {"directory": directory}, "data": entries}),
        ))
    }
}
