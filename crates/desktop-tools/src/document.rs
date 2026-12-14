//! Host-side path handling for the independent document parser and the
//! Office editing tools. The parser and office_oxide receive bytes only and
//! never open an ambient filesystem path; this module reads and writes through
//! the pinned directory handles (`docs/office-document-tools-design.zh-CN.md`).

use crate::{atomic_write_bytes, Target};
#[cfg(unix)]
use cap_std::fs::OpenOptionsExt;
use cap_std::fs::{Dir, File, OpenOptions};
use linden_feature_document::office::{self, Cell, Edit, Format, OfficeError};
use linden_feature_document::{DocumentTasks, FILE_LIMIT};
use linden_protocol::ToolDefinition as ModelToolDefinition;
use linden_tool_api::Cancellation;
use linden_tool_router::BackendFailure;
use serde::Deserialize;
use serde_json::{json, Map, Value};
use std::io::Read;
use std::path::PathBuf;
use std::path::{Component, Path};
use std::sync::atomic::{AtomicU64, Ordering};

static NEXT_READ_ID: AtomicU64 = AtomicU64::new(1);

/// Read only the canonical path already approved by ToolRouter. The caller
/// supplies a pinned workspace or one-call external directory handle. Every
/// component is opened without following a symlink on Unix, so an in-flight
/// directory swap cannot redirect this file read after authorization.
pub(crate) fn read_document(
    root: &Dir,
    relative: &Path,
    authorized_path: &Path,
    tasks: &DocumentTasks,
    cancel: &dyn Cancellation,
) -> Result<Value, BackendFailure> {
    let bytes = read_bytes(root, relative, cancel)?;
    let name = authorized_path
        .file_name()
        .and_then(|name| name.to_str())
        .ok_or(BackendFailure::InvalidInput)?;
    let running = tasks
        .begin_parse_bytes(
            format!(
                "local-document-{}",
                NEXT_READ_ID.fetch_add(1, Ordering::Relaxed)
            ),
            name.into(),
            bytes,
            None,
            None,
            false,
        )
        .map_err(|error| BackendFailure::Reported(error.code()))?;
    let result = running
        .finish_with_cancel(|| cancel.is_cancelled())
        .map_err(|error| match error.code() {
            "cancelled" => BackendFailure::Cancelled,
            code => BackendFailure::Reported(code),
        })?;
    Ok(json!({"content": result.text, "metadata": {"warnings": result.warnings}}))
}

/// A whole regular file under 50 MB, opened without following symlinks.
fn read_bytes(
    root: &Dir,
    relative: &Path,
    cancel: &dyn Cancellation,
) -> Result<Vec<u8>, BackendFailure> {
    if cancel.is_cancelled() {
        return Err(BackendFailure::Cancelled);
    }
    let mut file = open_regular_nofollow(root, relative)?;
    if file.metadata().map_err(|_| BackendFailure::Failed)?.len() >= FILE_LIMIT as u64 {
        return Err(BackendFailure::Reported(
            "Document exceeds 50 MB. Split it before reading.",
        ));
    }
    let mut bytes = Vec::new();
    let mut chunk = [0_u8; 8192];
    loop {
        if cancel.is_cancelled() {
            return Err(BackendFailure::Cancelled);
        }
        let count = file.read(&mut chunk).map_err(|_| BackendFailure::Failed)?;
        if count == 0 {
            break;
        }
        if bytes.len().saturating_add(count) >= FILE_LIMIT {
            return Err(BackendFailure::Reported(
                "Document exceeds 50 MB. Split it before reading.",
            ));
        }
        bytes.extend_from_slice(&chunk[..count]);
    }
    Ok(bytes)
}

pub(crate) const CREATE: &str = "linden_document_create";
pub(crate) const EDIT: &str = "linden_document_edit";
pub(crate) const CONVERT: &str = "linden_document_convert";

fn definition(name: &str, description: &str, input_schema: Value) -> ModelToolDefinition {
    ModelToolDefinition {
        name: name.into(),
        description: description.into(),
        input_schema,
    }
}

pub(crate) fn create_definition() -> ModelToolDefinition {
    definition(
        CREATE,
        "Create a new .docx, .xlsx or .pptx file (format from the extension) from Markdown in an approved folder: headings, paragraphs, lists and tables (in Excel, tables become rows). Never overwrites; edit existing documents with linden_document_edit.",
        json!({"type":"object","properties":{"path":{"type":"string"},"markdown":{"type":"string"}},"required":["path","markdown"],"additionalProperties":false}),
    )
}

pub(crate) fn edit_definition() -> ModelToolDefinition {
    definition(
        EDIT,
        "Edit a .docx, .pptx or .xlsx file in place, keeping its layout. Word and PowerPoint: `replace` (every occurrence). Excel: `set_cell` (sheet from 1, cell like \"B3\", value text, number or boolean, null clears; no formulas). All operations apply or none do; one that matches nothing fails the call. Read the document first; text split by formatting may need a shorter `find`. Cannot change formatting or add or remove paragraphs, slides, rows or pictures.",
        json!({
            "type":"object",
            "properties":{
                "path":{"type":"string"},
                "operations":{
                    "type":"array",
                    "minItems":1,
                    "maxItems":200,
                    "items":{
                        "oneOf":[
                            {"type":"object","properties":{"replace":{"type":"object","properties":{"find":{"type":"string","minLength":1},"with":{"type":"string"}},"required":["find","with"],"additionalProperties":false}},"required":["replace"],"additionalProperties":false},
                            {"type":"object","properties":{"set_cell":{"type":"object","properties":{"sheet":{"type":"integer","minimum":1},"cell":{"type":"string"},"value":{"type":["string","number","boolean","null"]}},"required":["sheet","cell","value"],"additionalProperties":false}},"required":["set_cell"],"additionalProperties":false}
                        ]
                    }
                }
            },
            "required":["path","operations"],
            "additionalProperties":false
        }),
    )
}

pub(crate) fn convert_definition() -> ModelToolDefinition {
    definition(
        CONVERT,
        "Convert a .doc, .xls or .ppt file to .docx, .xlsx or .pptx beside the original, which stays unchanged. Never overwrites; Excel keeps values, not formulas.",
        json!({"type":"object","properties":{"path":{"type":"string"}},"required":["path"],"additionalProperties":false}),
    )
}

fn format_of(path: &Path) -> Option<Format> {
    let extension = path.extension()?.to_str()?.to_ascii_lowercase();
    Some(match extension.as_str() {
        "docx" => Format::Docx,
        "xlsx" => Format::Xlsx,
        "pptx" => Format::Pptx,
        "doc" => Format::Doc,
        "xls" => Format::Xls,
        "ppt" => Format::Ppt,
        _ => return None,
    })
}

fn office_failure(error: OfficeError) -> BackendFailure {
    match error {
        OfficeError::TooLarge => {
            BackendFailure::Reported("The document exceeds 50 MB or is too complex.")
        }
        OfficeError::Unsafe => BackendFailure::Reported(
            "The document contains macros, embedded packages or encryption and cannot be edited.",
        ),
        OfficeError::Unsupported => {
            BackendFailure::Reported("This file format is not supported here.")
        }
        OfficeError::Operation(index) => BackendFailure::ReportedItem(
            "the operation could not be applied (check the sheet number and cell address).",
            index + 1,
        ),
        OfficeError::InvalidInput => BackendFailure::Reported("The document could not be opened."),
        OfficeError::Failed | OfficeError::MethodNotFound => BackendFailure::Failed,
    }
}

fn string_arg<'a>(input: &'a Map<String, Value>, key: &str) -> Result<&'a str, BackendFailure> {
    input
        .get(key)
        .and_then(Value::as_str)
        .ok_or(BackendFailure::InvalidInput)
}

pub(crate) fn create_document(
    root: &Dir,
    relative: &Path,
    display_path: &Path,
    input: &Map<String, Value>,
    cancel: &dyn Cancellation,
) -> Result<Value, BackendFailure> {
    let markdown = string_arg(input, "markdown")?;
    let format = format_of(relative)
        .filter(|format| *format == format.modern())
        .ok_or(BackendFailure::Reported(
            "The file name must end in .docx, .xlsx or .pptx.",
        ))?;
    let bytes = office::create(format, markdown).map_err(office_failure)?;
    atomic_write_bytes(root, relative, &bytes, Target::CreateOnly, cancel)?;
    Ok(json!({"path": display_path.to_string_lossy(), "bytes": bytes.len()}))
}

#[derive(Deserialize)]
#[serde(rename_all = "snake_case", deny_unknown_fields)]
enum OperationInput {
    Replace {
        find: String,
        with: String,
    },
    SetCell {
        sheet: usize,
        cell: String,
        value: Cell,
    },
}

pub(crate) fn edit_document(
    root: &Dir,
    relative: &Path,
    display_path: &Path,
    input: &Map<String, Value>,
    cancel: &dyn Cancellation,
) -> Result<Value, BackendFailure> {
    let format = format_of(relative).ok_or(BackendFailure::Reported(
        "Only .docx, .pptx and .xlsx files can be edited.",
    ))?;
    if format != format.modern() {
        return Err(BackendFailure::Reported(
            "Old .doc, .xls and .ppt files cannot be edited. Convert the file with linden_document_convert first.",
        ));
    }
    let operations: Vec<OperationInput> = input
        .get("operations")
        .cloned()
        .and_then(|value| serde_json::from_value(value).ok())
        .filter(|operations: &Vec<OperationInput>| (1..=200).contains(&operations.len()))
        .ok_or(BackendFailure::InvalidInput)?;
    let mut edits = Vec::with_capacity(operations.len());
    for (index, operation) in operations.iter().enumerate() {
        edits.push(match (operation, format) {
            (OperationInput::Replace { find, .. }, _) if find.is_empty() => {
                return Err(BackendFailure::ReportedItem(
                    "`find` must not be empty.",
                    index + 1,
                ))
            }
            (OperationInput::Replace { find, with }, Format::Docx | Format::Pptx) => {
                Edit::ReplaceText {
                    find,
                    replace: with,
                }
            }
            (OperationInput::SetCell { sheet, cell, value }, Format::Xlsx) if *sheet >= 1 => {
                Edit::SetCell {
                    sheet: sheet - 1,
                    reference: cell,
                    value,
                }
            }
            (OperationInput::SetCell { .. }, Format::Xlsx) => {
                return Err(BackendFailure::ReportedItem(
                    "sheets count from 1.",
                    index + 1,
                ))
            }
            (OperationInput::Replace { .. }, _) => {
                return Err(BackendFailure::ReportedItem(
                    "Excel files take set_cell operations, not replace.",
                    index + 1,
                ))
            }
            (OperationInput::SetCell { .. }, _) => {
                return Err(BackendFailure::ReportedItem(
                    "set_cell only applies to Excel files; use replace.",
                    index + 1,
                ))
            }
        });
    }
    let original = read_bytes(root, relative, cancel)?;
    let (bytes, changes) = office::edit(format, &original, &edits).map_err(office_failure)?;
    if let Some(index) = changes.iter().position(|count| *count == 0) {
        return Err(BackendFailure::ReportedItem(
            "the text was not found, so nothing was changed. Read the document again; text split by formatting may need a shorter `find`.",
            index + 1,
        ));
    }
    if cancel.is_cancelled() {
        return Err(BackendFailure::Cancelled);
    }
    atomic_write_bytes(root, relative, &bytes, Target::CreateOrReplace, cancel)?;
    Ok(json!({"path": display_path.to_string_lossy(), "changes": changes, "bytes": bytes.len()}))
}

pub(crate) fn convert_document(
    root: &Dir,
    relative: &Path,
    display_path: &Path,
    cancel: &dyn Cancellation,
) -> Result<Value, BackendFailure> {
    let format = format_of(relative)
        .filter(|format| *format != format.modern())
        .ok_or(BackendFailure::Reported(
            "Only old .doc, .xls and .ppt files can be converted.",
        ))?;
    let original = read_bytes(root, relative, cancel)?;
    let (modern, bytes) = office::convert_legacy(format, &original).map_err(office_failure)?;
    let extension = match modern {
        Format::Xlsx => "xlsx",
        Format::Pptx => "pptx",
        _ => "docx",
    };
    let target = relative.with_extension(extension);
    atomic_write_bytes(root, &target, &bytes, Target::CreateOnly, cancel)?;
    let shown: PathBuf = display_path.with_extension(extension);
    Ok(
        json!({"path": shown.to_string_lossy(), "from": display_path.to_string_lossy(), "bytes": bytes.len()}),
    )
}

#[cfg(unix)]
fn open_regular_nofollow(root: &Dir, relative: &Path) -> Result<File, BackendFailure> {
    let components = relative
        .components()
        .map(|component| match component {
            Component::Normal(part) => Ok(part),
            _ => Err(BackendFailure::Denied),
        })
        .collect::<Result<Vec<_>, _>>()?;
    let (file_name, directories) = components.split_last().ok_or(BackendFailure::Denied)?;
    let mut directory = root.try_clone().map_err(|_| BackendFailure::Failed)?;
    for part in directories {
        let mut options = OpenOptions::new();
        options.read(true);
        options.custom_flags(libc::O_DIRECTORY | libc::O_NOFOLLOW | libc::O_NONBLOCK);
        let next = directory
            .open_with(Path::new(part), &options)
            .map_err(|_| BackendFailure::Denied)?;
        directory = Dir::from_std_file(next.into_std());
    }
    let mut options = OpenOptions::new();
    options.read(true);
    options.custom_flags(libc::O_NOFOLLOW | libc::O_NONBLOCK);
    let file = directory
        .open_with(Path::new(file_name), &options)
        .map_err(|_| BackendFailure::Denied)?;
    if !file
        .metadata()
        .map_err(|_| BackendFailure::Failed)?
        .is_file()
    {
        return Err(BackendFailure::Denied);
    }
    Ok(file)
}

#[cfg(not(unix))]
fn open_regular_nofollow(_root: &Dir, _relative: &Path) -> Result<File, BackendFailure> {
    // A capability root still prevents escaping its directory, but without a
    // verified no-follow component walk we cannot bind the approved canonical
    // pathname to the file opened after an in-flight reparse-point swap.
    Err(BackendFailure::Denied)
}
