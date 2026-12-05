#[cfg(any(feature = "pdf", feature = "office"))]
use base64::Engine;
#[cfg(feature = "pdf")]
use linden_feature_document::Inspection;
#[cfg(any(feature = "pdf", feature = "office"))]
use linden_feature_document::{DocumentTasks, ParseInput};

#[cfg(any(feature = "pdf", feature = "office"))]
fn fixture(name: &str) -> Vec<u8> {
    std::fs::read(format!(
        "{}/tests/fixtures/{name}",
        env!("CARGO_MANIFEST_DIR")
    ))
    .unwrap()
}
#[cfg(any(feature = "pdf", feature = "office"))]
fn parse(
    name: &str,
) -> Result<linden_feature_document::DocumentResult, linden_feature_document::DocumentError> {
    DocumentTasks::new().parse(ParseInput {
        id: name.into(),
        name: name.into(),
        base64: base64::engine::general_purpose::STANDARD.encode(fixture(name)),
        inspection: None,
        language: None,
        ocr: true,
    })
}

#[cfg(feature = "pdf")]
#[test]
fn pdf_text_pages_and_scan() {
    let value = parse("text.pdf").unwrap();
    assert!(
        value.text.contains("Plugin PDF document test"),
        "{}",
        value.text
    );
    assert_eq!(value.warnings, ["pdf-text"]);
    assert_eq!(parse("scan.pdf").unwrap_err().code(), "empty");
    let inspection = DocumentTasks::new()
        .parse(ParseInput {
            id: "page-count".into(),
            name: "text.pdf".into(),
            base64: base64::engine::general_purpose::STANDARD.encode(fixture("text.pdf")),
            inspection: Some(Inspection { pages: true }),
            language: None,
            ocr: false,
        })
        .unwrap();
    assert_eq!(inspection.pages, Some(1));
    assert_eq!(inspection.inspected, Some(true));
}

#[cfg(feature = "pdf")]
#[test]
fn mixed_pdf_keeps_text_page_and_recognizes_scan_page() {
    let Some(component) = std::env::var_os("LINDEN_TESSERACT_BIN") else {
        return;
    };
    if std::process::Command::new(component)
        .arg("--version")
        .output()
        .is_err()
    {
        return;
    }
    let result = parse("english-mixed.pdf").unwrap();
    assert!(result.text.contains("Plugin PDF document test"));
    assert!(result.text.contains("LINDEN OCR MODULE TEST"));
    assert_eq!(result.warnings, ["pdf-text", "pdf-ocr"]);
}

#[cfg(feature = "pdf")]
#[test]
fn mixed_pdf_keeps_a_blank_page_without_running_ocr() {
    use lopdf::{dictionary, Document, Object, Stream};

    let mut document = Document::with_version("1.5");
    let pages = document.new_object_id();
    let font = document.add_object(dictionary! {
        "Type" => "Font", "Subtype" => "Type1", "BaseFont" => "Helvetica"
    });
    let content = document.add_object(Stream::new(
        dictionary! {},
        b"BT /F1 12 Tf 50 750 Td (Readable first page text in the mixed document) Tj ET".to_vec(),
    ));
    let text_page = document.add_object(dictionary! {
        "Type" => "Page", "Parent" => pages,
        "MediaBox" => vec![0.into(), 0.into(), 595.into(), 842.into()],
        "Resources" => dictionary! { "Font" => dictionary! { "F1" => font } },
        "Contents" => content,
    });
    let scan_content = document.add_object(Stream::new(dictionary! {}, Vec::new()));
    let scan_page = document.add_object(dictionary! {
        "Type" => "Page", "Parent" => pages,
        "MediaBox" => vec![0.into(), 0.into(), 595.into(), 842.into()],
        "Contents" => scan_content,
    });
    document.objects.insert(
        pages,
        Object::Dictionary(dictionary! {
            "Type" => "Pages", "Kids" => vec![text_page.into(), scan_page.into()], "Count" => 2,
        }),
    );
    let catalog = document.add_object(dictionary! { "Type" => "Catalog", "Pages" => pages });
    document.trailer.set("Root", catalog);
    let mut bytes = Vec::new();
    document.save_to(&mut bytes).unwrap();

    let input = ParseInput {
        id: "mixed".into(),
        name: "mixed.pdf".into(),
        base64: base64::engine::general_purpose::STANDARD.encode(bytes),
        inspection: None,
        language: None,
        ocr: true,
    };
    assert_eq!(
        DocumentTasks::new()
            .parse(ParseInput {
                ocr: false,
                ..input.clone()
            })
            .unwrap_err()
            .code(),
        "ocr-required"
    );
    let result = DocumentTasks::new().parse(input).unwrap();
    assert!(result.text.contains("Readable first page text"));
    assert!(result.text.contains("[Page 2]"));
    assert_eq!(result.warnings, ["pdf-text"]);
}

#[cfg(feature = "office")]
#[test]
fn modern_office_real_fixtures() {
    for (file, text) in [
        ("word.docx", "中文 Word document"),
        ("slides.pptx", "Speaker note"),
        ("budget.xlsx", "SUM(1,2)"),
    ] {
        let parsed = parse(file).unwrap_or_else(|e| panic!("{file}: {e}"));
        assert!(parsed.text.contains(text), "{file}: {}", parsed.text);
        assert_eq!(parsed.warnings, ["office-text"]);
    }
    assert_eq!(parse("encrypted.docx").unwrap_err().code(), "encrypted");
}

#[cfg(feature = "office")]
#[test]
fn excel_text_gives_cell_addresses_and_formulas() {
    let parsed = parse("formula.xlsx").unwrap();
    assert_eq!(
        parsed.text,
        "## Budget\n\n|   | A | B | C |\n| --- | --- | --- | --- |\n| 1 | 120 | 80 | 400 (=SUM(A1:B1)*2) |"
    );
    // Old XLS files keep cached values only, and say so.
    let legacy = parse("office97.xls").unwrap();
    assert!(legacy
        .warnings
        .contains(&"legacy-xls-no-formulas".to_owned()));
}

#[cfg(feature = "office")]
#[test]
fn office_edit_applies_every_operation_or_none() {
    use linden_feature_document::office::{self, Cell, Edit, Format, OfficeError};
    let workbook = fixture("formula.xlsx");
    let number = Cell::Number(12.5);
    let text = Cell::Text("备注".into());
    let (edited, changes) = office::edit(
        Format::Xlsx,
        &workbook,
        &[
            Edit::SetCell {
                sheet: 0,
                reference: "A1",
                value: &number,
            },
            Edit::SetCell {
                sheet: 0,
                reference: "D2",
                value: &text,
            },
        ],
    )
    .unwrap();
    assert_eq!(changes, [1, 1]);
    let reread = DocumentTasks::new()
        .parse(ParseInput {
            id: "edited".into(),
            name: "edited.xlsx".into(),
            base64: base64::engine::general_purpose::STANDARD.encode(&edited),
            inspection: None,
            language: None,
            ocr: false,
        })
        .unwrap();
    assert!(reread.text.contains("| 1 | 12.5 | 80 |"), "{}", reread.text);
    assert!(
        reread.text.contains("| 2 | | | | 备注 |"),
        "{}",
        reread.text
    );

    let words = fixture("word.docx");
    let (_, changes) = office::edit(
        Format::Docx,
        &words,
        &[
            Edit::ReplaceText {
                find: "Word",
                replace: "Writer",
            },
            Edit::ReplaceText {
                find: "NOT PRESENT",
                replace: "x",
            },
        ],
    )
    .unwrap();
    // The caller decides what an unmatched operation means; the counts say which one.
    assert_eq!(changes[1], 0);
    assert!(changes[0] >= 1);
    // A cell address that is not one fails that operation by position.
    assert_eq!(
        office::edit(
            Format::Xlsx,
            &workbook,
            &[
                Edit::SetCell {
                    sheet: 0,
                    reference: "B2",
                    value: &number
                },
                Edit::SetCell {
                    sheet: 0,
                    reference: "not a cell",
                    value: &number
                },
            ],
        )
        .unwrap_err(),
        OfficeError::Operation(1)
    );
}

#[cfg(feature = "office")]
#[test]
fn legacy_office_real_fixtures() {
    for (file, text) in [
        ("word97.doc", "This is a simple file created with Word 97"),
        ("budget.xls", "旧版预算"),
        ("slides.ppt", "旧版中文幻灯片"),
        ("office97.doc", "LINDEN_DOC_7429"),
        ("office97.xls", "LINDEN_XLS_8531"),
        ("office97.ppt", "LINDEN_PPT_9642"),
    ] {
        let parsed = parse(file).unwrap_or_else(|e| panic!("{file}: {e}"));
        assert!(parsed.text.contains(text), "{file}: {}", parsed.text);
    }
    let word = parse("office97.doc").unwrap();
    assert!(word.text.contains("书籍"));
    let spreadsheet = parse("office97.xls").unwrap();
    assert!(
        spreadsheet.text.contains("| 总额 | 200 |"),
        "{}",
        spreadsheet.text
    );
    let slides = parse("office97.ppt").unwrap();
    assert!(slides.text.contains("LINDEN_NOTES_2753"));
}
