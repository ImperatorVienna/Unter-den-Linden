use std::io::{Cursor, Write};

pub const DOCX: &str = "application/vnd.openxmlformats-officedocument.wordprocessingml.document";
pub const XLSX: &str = "application/vnd.openxmlformats-officedocument.spreadsheetml.sheet";
pub const PPTX: &str = "application/vnd.openxmlformats-officedocument.presentationml.presentation";

pub fn fixture(mime: &str) -> Vec<u8> {
    let (part, content_type, root) = match mime {
        DOCX => (
            "word/document.xml",
            "application/vnd.openxmlformats-officedocument.wordprocessingml.document.main+xml",
            "document",
        ),
        XLSX => (
            "xl/workbook.xml",
            "application/vnd.openxmlformats-officedocument.spreadsheetml.sheet.main+xml",
            "workbook",
        ),
        PPTX => (
            "ppt/presentation.xml",
            "application/vnd.openxmlformats-officedocument.presentationml.presentation.main+xml",
            "presentation",
        ),
        _ => panic!("unsupported Office fixture MIME"),
    };
    let mut writer = zip::ZipWriter::new(Cursor::new(Vec::new()));
    let options =
        zip::write::SimpleFileOptions::default().compression_method(zip::CompressionMethod::Stored);
    writer.start_file("[Content_Types].xml", options).unwrap();
    writer
        .write_all(
            format!(
                "<Types><Override PartName=\"/{part}\" ContentType=\"{content_type}\"/></Types>"
            )
            .as_bytes(),
        )
        .unwrap();
    writer.start_file(part, options).unwrap();
    writer.write_all(format!("<{root}/>").as_bytes()).unwrap();
    writer.finish().unwrap().into_inner()
}
