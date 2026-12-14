#![cfg(feature = "office")]
use base64::Engine;
use linden_feature_document::{DocumentTasks, ParseInput};
use std::io::{Cursor, Write};
use zip::write::SimpleFileOptions;

fn archive(entries: &[(&str, &str)]) -> Vec<u8> {
    let mut writer = zip::ZipWriter::new(Cursor::new(Vec::new()));
    let options = SimpleFileOptions::default().compression_method(zip::CompressionMethod::Stored);
    for (name, content) in entries {
        writer.start_file(*name, options).unwrap();
        writer.write_all(content.as_bytes()).unwrap();
    }
    writer.finish().unwrap().into_inner()
}
fn parse(bytes: &[u8], name: &str) -> &'static str {
    DocumentTasks::new()
        .parse(ParseInput {
            id: "security".into(),
            name: name.into(),
            base64: base64::engine::general_purpose::STANDARD.encode(bytes),
            inspection: None,
            language: None,
            ocr: false,
        })
        .unwrap_err()
        .code()
}

#[test]
fn rejects_archive_traversal_macros_and_entities_before_text_extraction() {
    let parts = [
        ("[Content_Types].xml", "<Types/>"),
        (
            "word/document.xml",
            "<w:document><w:p><w:t>hello</w:t></w:p></w:document>",
        ),
    ];
    let mut traversal = parts.to_vec();
    traversal.push(("../outside.xml", "<x/>"));
    assert_eq!(parse(&archive(&traversal), "a.docx"), "unsafe");
    let mut macro_archive = parts.to_vec();
    macro_archive.push(("word/vbaProject.bin", "macro"));
    assert_eq!(parse(&archive(&macro_archive), "a.docx"), "unsafe");
    let entity = archive(&[
        ("[Content_Types].xml", "<Types/>"),
        (
            "word/document.xml",
            "<!DOCTYPE x [<!ENTITY x SYSTEM 'file:///etc/passwd'>]><w:document>&x;</w:document>",
        ),
    ]);
    assert_eq!(parse(&entity, "a.docx"), "unsafe");
}

#[test]
fn malformed_cfb_header_does_not_panic_or_claim_text() {
    let mut bytes = vec![0u8; 512];
    bytes[..8].copy_from_slice(&[0xd0, 0xcf, 0x11, 0xe0, 0xa1, 0xb1, 0x1a, 0xe1]);
    for seed in 0..64u32 {
        let mut value = seed.wrapping_add(1);
        for byte in bytes.iter_mut().skip(8) {
            value = value.wrapping_mul(1_664_525).wrapping_add(1_013_904_223);
            *byte = (value >> 24) as u8;
        }
        assert_eq!(parse(&bytes, "a.doc"), "format");
    }
}
