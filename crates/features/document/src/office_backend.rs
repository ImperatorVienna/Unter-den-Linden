//! Office reading and editing inside the core. Hosts authorize paths and save bytes.

use crate::{DocumentError, DocumentResult, FILE_LIMIT, TEXT_LIMIT};
use base64::Engine;
use office_oxide::create::{create_from_ir_to_writer, create_from_markdown_to_writer};
use office_oxide::edit::EditableDocument;
use office_oxide::format::DocumentFormat;
use office_oxide::options::ParseOptions;
use office_oxide::xlsx::edit::CellValue;
use office_oxide::Document;
use serde::{Deserialize, Serialize};
use serde_json::{json, Value};
use std::collections::HashSet;
use std::io::Cursor;
use std::io::Read;
use zip::ZipArchive;

pub(crate) fn extract(bytes: &[u8], extension: &str) -> crate::Result<DocumentResult> {
    let format = match extension {
        "docx" => DocumentFormat::Docx,
        "xlsx" => DocumentFormat::Xlsx,
        "pptx" => DocumentFormat::Pptx,
        "doc" => DocumentFormat::Doc,
        "xls" => DocumentFormat::Xls,
        "ppt" => DocumentFormat::Ppt,
        _ => return Err(DocumentError::new("unsupported")),
    };
    if matches!(
        format,
        DocumentFormat::Docx | DocumentFormat::Xlsx | DocumentFormat::Pptx
    ) {
        if bytes.starts_with(&[0xd0, 0xcf, 0x11, 0xe0, 0xa1, 0xb1, 0x1a, 0xe1]) {
            return Err(DocumentError::new("encrypted"));
        }
        validate_package(bytes)?;
    }
    let document =
        Document::from_reader_with(Cursor::new(bytes.to_vec()), format, &ParseOptions::strict())
            .map_err(map_parse_error)?;
    // Excel is written cell by cell so the model sees each cell's address and
    // formula; the library's Markdown keeps cached values only.
    let text = if format == DocumentFormat::Xlsx {
        xlsx_text(bytes)?
    } else {
        document.to_markdown_with(Default::default())
    };
    if text.encode_utf16().count() > TEXT_LIMIT {
        return Err(DocumentError::new("text-limit"));
    }
    if text.trim().is_empty() {
        return Err(DocumentError::new("empty"));
    }
    Ok(DocumentResult {
        text,
        warnings: if extension == "xls" {
            // office_oxide does not decode BIFF formulas: cached values only.
            vec![
                "legacy-text".into(),
                "office-text".into(),
                "legacy-xls-no-formulas".into(),
            ]
        } else if matches!(extension, "doc" | "ppt") {
            vec!["legacy-text".into(), "office-text".into()]
        } else {
            vec!["office-text".into()]
        },
        pages: None,
        inspected: None,
    })
}

/// Spreadsheet column letters for a 0-based index (0 → A, 26 → AA).
fn column_name(mut index: u32) -> String {
    let mut name = Vec::new();
    loop {
        name.push(b'A' + (index % 26) as u8);
        if index < 26 {
            break;
        }
        index = index / 26 - 1;
    }
    name.reverse();
    String::from_utf8(name).unwrap_or_default()
}

fn table_text(value: &str) -> String {
    value
        .replace('|', "\\|")
        .replace("\r\n", " ")
        .replace(['\n', '\r'], " ")
}

/// Each sheet as a table headed by column letters with a row-number column,
/// so every value has the address `linden_document_edit` uses. A formula cell
/// shows its cached value followed by the formula: `400 (=SUM(A1:B1)*2)`.
fn xlsx_text(bytes: &[u8]) -> crate::Result<String> {
    let mut workbook = office_oxide::xlsx::XlsxDocument::from_reader(Cursor::new(bytes))
        .map_err(|error| map_parse_error(error.into()))?;
    let _ = workbook.ensure_styles();
    let mut text = String::new();
    for sheet in &workbook.worksheets {
        let cells = sheet
            .rows
            .iter()
            .flat_map(|row| row.cells.iter())
            .filter_map(|cell| {
                let value = workbook.format_cell_value(cell);
                let shown = match cell.formula() {
                    Some(formula) if value.is_empty() => format!("={formula}"),
                    Some(formula) => format!("{value} (={formula})"),
                    None if value.is_empty() => return None,
                    None => value,
                };
                Some((cell.reference.row, cell.reference.col, table_text(&shown)))
            })
            .collect::<Vec<_>>();
        text.push_str(&format!("## {}\n\n", table_text(&sheet.name)));
        let (Some(first), Some(last)) = (
            cells.iter().map(|cell| cell.1).min(),
            cells.iter().map(|cell| cell.1).max(),
        ) else {
            text.push_str("(empty sheet)\n\n");
            continue;
        };
        text.push_str("|   |");
        for column in first..=last {
            text.push_str(&format!(" {} |", column_name(column)));
        }
        text.push_str("\n| --- |");
        for _ in first..=last {
            text.push_str(" --- |");
        }
        let mut rows = std::collections::BTreeMap::<u32, Vec<(u32, String)>>::new();
        for (index, column, value) in cells {
            rows.entry(index).or_default().push((column, value));
        }
        for (index, mut row) in rows {
            row.sort_by_key(|cell| cell.0);
            text.push_str(&format!("\n| {} |", index + 1));
            let mut next = first;
            for (column, value) in row {
                text.push_str(&" |".repeat(column.saturating_sub(next) as usize));
                text.push_str(&format!(" {value} |"));
                next = column + 1;
            }
            text.push_str(&" |".repeat((last + 1).saturating_sub(next) as usize));
        }
        text.push_str("\n\n");
    }
    Ok(text.trim_end().to_owned())
}

fn map_parse_error(error: office_oxide::OfficeError) -> DocumentError {
    match error {
        office_oxide::OfficeError::Incomplete(_) => DocumentError::new("complex"),
        office_oxide::OfficeError::UnsupportedFormat(reason)
            if reason.contains("password") || reason.contains("encrypt") =>
        {
            DocumentError::new("encrypted")
        }
        _ => DocumentError::new("format"),
    }
}

fn validate_package(bytes: &[u8]) -> crate::Result<()> {
    let mut archive =
        ZipArchive::new(Cursor::new(bytes)).map_err(|_| DocumentError::new("format"))?;
    if archive.len() > 10_000 {
        return Err(DocumentError::new("complex"));
    }
    let mut names = HashSet::new();
    let mut xml_size = 0u64;
    for index in 0..archive.len() {
        let mut part = archive
            .by_index(index)
            .map_err(|_| DocumentError::new("format"))?;
        let name = part
            .name()
            .map_err(|_| DocumentError::new("format"))?
            .into_owned();
        let lower = name.to_ascii_lowercase();
        if !names.insert(lower.clone()) {
            return Err(DocumentError::new("unsafe"));
        }
        if name.starts_with('/')
            || name.contains('\\')
            || name.split('/').any(|piece| piece == "..")
            || lower.contains("vbaproject")
            || lower.contains("embeddings/")
        {
            return Err(DocumentError::new("unsafe"));
        }
        if part.encrypted() {
            return Err(DocumentError::new("encrypted"));
        }
        if lower.ends_with(".xml") || lower.ends_with(".rels") {
            xml_size = xml_size.saturating_add(part.size());
            if part.size() > 20_000_000 || xml_size > 80_000_000 {
                return Err(DocumentError::new("complex"));
            }
            let mut xml = Vec::new();
            part.by_ref()
                .take(20_000_001)
                .read_to_end(&mut xml)
                .map_err(|_| DocumentError::new("format"))?;
            if xml.len() > 20_000_000 {
                return Err(DocumentError::new("complex"));
            }
            let xml = String::from_utf8(xml).map_err(|_| DocumentError::new("format"))?;
            let upper = xml.to_ascii_uppercase();
            if upper.contains("<!DOCTYPE") || upper.contains("<!ENTITY") {
                return Err(DocumentError::new("unsafe"));
            }
        }
    }
    Ok(())
}

#[derive(Clone, Copy, Debug, Deserialize, Eq, PartialEq, Serialize)]
#[serde(rename_all = "lowercase")]
pub enum Format {
    Docx,
    Xlsx,
    Pptx,
    Doc,
    Xls,
    Ppt,
}

impl Format {
    fn native(self) -> DocumentFormat {
        match self {
            Self::Docx => DocumentFormat::Docx,
            Self::Xlsx => DocumentFormat::Xlsx,
            Self::Pptx => DocumentFormat::Pptx,
            Self::Doc => DocumentFormat::Doc,
            Self::Xls => DocumentFormat::Xls,
            Self::Ppt => DocumentFormat::Ppt,
        }
    }

    pub fn modern(self) -> Self {
        match self {
            Self::Doc => Self::Docx,
            Self::Xls => Self::Xlsx,
            Self::Ppt => Self::Pptx,
            other => other,
        }
    }
}

#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub enum OfficeError {
    InvalidInput,
    Unsupported,
    TooLarge,
    Failed,
    MethodNotFound,
    /// The package failed the same safety checks as reading (macros,
    /// embedded packages, entities, encryption).
    Unsafe,
    /// Operation number `n` (0-based) could not be applied.
    Operation(usize),
}

impl OfficeError {
    pub fn code(self) -> &'static str {
        match self {
            Self::InvalidInput => "invalid-request",
            Self::Unsupported => "unsupported",
            Self::TooLarge => "size",
            Self::Failed => "office-failed",
            Self::MethodNotFound => "method-not-found",
            Self::Unsafe => "unsafe",
            Self::Operation(_) => "operation-failed",
        }
    }
}

pub type Result<T> = std::result::Result<T, OfficeError>;

pub enum Edit<'a> {
    ReplaceText {
        find: &'a str,
        replace: &'a str,
    },
    /// `sheet` is 0-based, in workbook order.
    SetCell {
        sheet: usize,
        reference: &'a str,
        value: &'a Cell,
    },
}

/// A value written into a spreadsheet cell: text, number, true/false, or
/// `null` to clear it. Formulas cannot be written (office_oxide 0.1.17).
#[derive(Clone, Debug, Deserialize, PartialEq)]
#[serde(untagged)]
pub enum Cell {
    Empty(()),
    Boolean(bool),
    Number(f64),
    Text(String),
}

pub fn create(format: Format, markdown: &str) -> Result<Vec<u8>> {
    if format != format.modern() {
        return Err(OfficeError::Unsupported);
    }
    if markdown.encode_utf16().count() > TEXT_LIMIT {
        return Err(OfficeError::TooLarge);
    }
    let mut output = Cursor::new(Vec::new());
    create_from_markdown_to_writer(markdown, format.native(), &mut output)
        .map_err(|_| OfficeError::Failed)?;
    bounded(output.into_inner())
}

/// Applies every operation, then writes the document once. Returns the new
/// bytes and, per operation, how many places it changed (a cell counts 1).
pub fn edit(
    format: Format,
    bytes: &[u8],
    operations: &[Edit<'_>],
) -> Result<(Vec<u8>, Vec<usize>)> {
    if format != format.modern() {
        return Err(OfficeError::Unsupported);
    }
    if bytes.len() >= FILE_LIMIT {
        return Err(OfficeError::TooLarge);
    }
    // The same package checks as reading: no macros, embedded packages,
    // entities or path tricks reach the editor.
    validate_package(bytes).map_err(|error| match error.code() {
        "unsafe" | "encrypted" => OfficeError::Unsafe,
        "complex" => OfficeError::TooLarge,
        _ => OfficeError::InvalidInput,
    })?;
    let mut document = EditableDocument::from_reader(Cursor::new(bytes), format.native())
        .map_err(|_| OfficeError::InvalidInput)?;
    let mut changed = Vec::with_capacity(operations.len());
    for (index, operation) in operations.iter().enumerate() {
        let failed = |_| OfficeError::Operation(index);
        changed.push(match operation {
            Edit::ReplaceText { find, replace } => {
                document.replace_text(find, replace).map_err(failed)?
            }
            Edit::SetCell {
                sheet,
                reference,
                value,
            } => {
                let value = match value {
                    Cell::Empty(()) => CellValue::Empty,
                    Cell::Boolean(value) => CellValue::Boolean(*value),
                    Cell::Number(value) if value.is_finite() => CellValue::Number(*value),
                    Cell::Number(_) => return Err(OfficeError::Operation(index)),
                    Cell::Text(value) => CellValue::String(value.clone()),
                };
                document
                    .set_cell(*sheet, reference, value)
                    .map_err(failed)?;
                1
            }
        });
    }
    let mut output = Cursor::new(Vec::new());
    document
        .write_to(&mut output)
        .map_err(|_| OfficeError::Failed)?;
    Ok((bounded(output.into_inner())?, changed))
}

/// Conversion produces a new OOXML file; it does not edit the binary original.
pub fn convert_legacy(format: Format, bytes: &[u8]) -> Result<(Format, Vec<u8>)> {
    if format == format.modern() {
        return Err(OfficeError::Unsupported);
    }
    if bytes.len() >= FILE_LIMIT {
        return Err(OfficeError::TooLarge);
    }
    let document = Document::from_reader(Cursor::new(bytes.to_vec()), format.native())
        .map_err(|_| OfficeError::InvalidInput)?;
    let mut output = Cursor::new(Vec::new());
    create_from_ir_to_writer(&document.to_ir(), format.modern().native(), &mut output)
        .map_err(|_| OfficeError::Failed)?;
    Ok((format.modern(), bounded(output.into_inner())?))
}

fn bounded(bytes: Vec<u8>) -> Result<Vec<u8>> {
    if bytes.len() >= FILE_LIMIT {
        return Err(OfficeError::TooLarge);
    }
    Ok(bytes)
}

/// Host-independent JSON interface. Hosts still own path authorization and saving.
pub fn call(method: &str, input: Value) -> Result<Value> {
    fn decode<T: for<'de> Deserialize<'de>>(input: Value) -> Result<T> {
        serde_json::from_value(input).map_err(|_| OfficeError::InvalidInput)
    }
    match method {
        "create" => {
            let input: CreateInput = decode(input)?;
            Ok(
                json!({"base64": base64::engine::general_purpose::STANDARD.encode(create(input.format, &input.markdown)?)}),
            )
        }
        "edit" => {
            let input: EditInput = decode(input)?;
            let bytes = decode_bytes(&input.base64)?;
            let operations = input
                .operations
                .iter()
                .map(|operation| match operation {
                    OperationInput::ReplaceText { find, replace } => {
                        Edit::ReplaceText { find, replace }
                    }
                    OperationInput::SetCell {
                        sheet,
                        reference,
                        value,
                    } => Edit::SetCell {
                        sheet: *sheet,
                        reference,
                        value,
                    },
                })
                .collect::<Vec<_>>();
            let (bytes, changed) = edit(input.format, &bytes, &operations)?;
            let changed = changed.iter().sum::<usize>();
            Ok(
                json!({"base64": base64::engine::general_purpose::STANDARD.encode(bytes), "changed": changed}),
            )
        }
        "convert" => {
            let input: ConvertInput = decode(input)?;
            let (format, bytes) = convert_legacy(input.format, &decode_bytes(&input.base64)?)?;
            Ok(
                json!({"format": format, "base64": base64::engine::general_purpose::STANDARD.encode(bytes)}),
            )
        }
        _ => Err(OfficeError::MethodNotFound),
    }
}

fn decode_bytes(value: &str) -> Result<Vec<u8>> {
    if value.len() > FILE_LIMIT.div_ceil(3) * 4 {
        return Err(OfficeError::TooLarge);
    }
    let bytes = base64::engine::general_purpose::STANDARD
        .decode(value)
        .map_err(|_| OfficeError::InvalidInput)?;
    if base64::engine::general_purpose::STANDARD.encode(&bytes) != value {
        return Err(OfficeError::InvalidInput);
    }
    if bytes.len() >= FILE_LIMIT {
        return Err(OfficeError::TooLarge);
    }
    Ok(bytes)
}

#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
struct CreateInput {
    format: Format,
    markdown: String,
}

#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
struct EditInput {
    format: Format,
    base64: String,
    operations: Vec<OperationInput>,
}

#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
struct ConvertInput {
    format: Format,
    base64: String,
}

#[derive(Deserialize)]
#[serde(tag = "kind", rename_all = "snake_case", deny_unknown_fields)]
enum OperationInput {
    ReplaceText {
        find: String,
        replace: String,
    },
    SetCell {
        sheet: usize,
        reference: String,
        value: Cell,
    },
}
