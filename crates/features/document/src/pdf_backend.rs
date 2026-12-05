//! Extract PDF text by page, rendering only pages whose text layer is missing.
use crate::{ocr_backend, DocumentError, DocumentResult, Result, TEXT_LIMIT};
use hayro::hayro_interpret::InterpreterSettings;
use hayro::hayro_syntax::Pdf;
use hayro::vello_cpu::color::palette::css::WHITE;
use hayro::{render, PixmapSettings, RenderCache, RenderSettings};
use lopdf::{Document, Error as PdfError, LoadOptions};

const MAX_PAGES: usize = 1000;
const MAX_STREAM: usize = 20_000_000;
const MAX_OCR_PDF: usize = 50_000_000;
const MAX_RENDER_PIXELS: f32 = 8_000_000.0;

fn open(bytes: &[u8]) -> Result<Document> {
    let doc =
        Document::load_mem_with_options(bytes, LoadOptions::with_max_decompressed_size(MAX_STREAM))
            .map_err(map_pdf_error)?;
    if doc.is_encrypted() || doc.was_encrypted() {
        return Err(DocumentError::new("encrypted"));
    }
    Ok(doc)
}

fn map_pdf_error(error: PdfError) -> DocumentError {
    match error {
        PdfError::InvalidPassword => DocumentError::new("encrypted"),
        PdfError::Decompress(_) | PdfError::RecursionLimit => DocumentError::new("complex"),
        _ => DocumentError::new("format"),
    }
}

pub(crate) fn inspect(bytes: &[u8]) -> Result<DocumentResult> {
    let doc = open(bytes)?;
    let pages = doc.get_pages().len();
    if pages > MAX_PAGES {
        return Err(DocumentError::new("complex"));
    }
    Ok(DocumentResult {
        text: String::new(),
        warnings: Vec::new(),
        pages: Some(pages as u32),
        inspected: Some(true),
    })
}

pub(crate) fn extract(
    bytes: &[u8],
    language: &str,
    ocr: bool,
    mut progress: impl FnMut(u32, u32) -> Result<()>,
) -> Result<DocumentResult> {
    let doc = open(bytes)?;
    let pages = doc.get_pages();
    if pages.len() > MAX_PAGES {
        return Err(DocumentError::new("complex"));
    }
    let total = pages.len() as u32;
    let mut page_texts = Vec::with_capacity(pages.len());
    for number in pages.keys().copied() {
        progress(number, total)?;
        page_texts.push((
            number,
            doc.extract_text_with_limit(&[number], MAX_STREAM)
                .map_err(map_pdf_error)?,
        ));
    }
    let missing = page_texts
        .iter()
        .enumerate()
        .filter_map(|(index, (_, text))| {
            (text.chars().filter(|c| !c.is_whitespace()).take(20).count() < 20).then_some(index)
        })
        .collect::<Vec<_>>();
    if !missing.is_empty() {
        if !ocr {
            return Err(DocumentError::new("ocr-required"));
        }
        if bytes.len() > MAX_OCR_PDF {
            return Err(DocumentError::new("complex"));
        }
        let rendered = Pdf::new(bytes.to_vec()).map_err(|_| DocumentError::new("format"))?;
        let cache = RenderCache::new();
        let mut recognized_pages = 0;
        for index in &missing {
            progress(page_texts[*index].0, total)?;
            let Some(png) = render_for_ocr(&rendered, *index, &cache)? else {
                continue;
            };
            let text = ocr_backend::recognize_image(&png, language, || {
                progress(page_texts[*index].0, total)
            })?;
            if text.trim().is_empty() {
                return Err(DocumentError::new("ocr-empty"));
            }
            page_texts[*index].1 = text;
            recognized_pages += 1;
        }
        if page_texts.iter().all(|(_, text)| text.trim().is_empty()) {
            return Err(DocumentError::new("empty"));
        }
        return finish(page_texts, recognized_pages > 0);
    }
    finish(page_texts, false)
}

fn render_for_ocr<'a>(
    pdf: &'a Pdf,
    page_index: usize,
    cache: &RenderCache<'a>,
) -> Result<Option<Vec<u8>>> {
    let page = pdf
        .pages()
        .get(page_index)
        .ok_or(DocumentError::new("format"))?;
    let (width, height) = page.render_dimensions();
    if !width.is_finite()
        || !height.is_finite()
        || width <= 0.0
        || height <= 0.0
        || width * height > MAX_RENDER_PIXELS
    {
        return Err(DocumentError::new("complex"));
    }
    let scale = 2.0_f32
        .min((MAX_RENDER_PIXELS / (width * height)).sqrt())
        .min(8192.0 / width.max(height));
    let pixmap = render(
        page,
        cache,
        &InterpreterSettings::default(),
        &RenderSettings::default(),
        &PixmapSettings {
            x_scale: scale,
            y_scale: scale,
            bg_color: WHITE,
        },
    );
    if pixmap
        .data_as_u8_slice()
        .as_chunks::<4>()
        .0
        .iter()
        .all(|pixel| pixel[..3].iter().all(|component| *component >= 250))
    {
        return Ok(None);
    }
    pixmap
        .into_png()
        .map(Some)
        .map_err(|_| DocumentError::new("complex"))
}

fn finish(page_texts: Vec<(u32, String)>, used_ocr: bool) -> Result<DocumentResult> {
    if page_texts.is_empty() {
        return Err(DocumentError::new("empty"));
    }
    let mut output = String::new();
    let mut units = 0;
    for (number, text) in page_texts {
        let chunk = format!("\n[Page {number}]\n{text}");
        units += chunk.encode_utf16().count();
        if units > TEXT_LIMIT {
            return Err(DocumentError::new("text-limit"));
        }
        output.push_str(&chunk);
    }
    Ok(DocumentResult {
        text: output,
        warnings: if !used_ocr {
            vec!["pdf-text".into()]
        } else {
            vec!["pdf-text".into(), "pdf-ocr".into()]
        },
        pages: None,
        inspected: None,
    })
}
