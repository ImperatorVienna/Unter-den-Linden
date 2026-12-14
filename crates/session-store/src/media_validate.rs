//! Bounded validation of image and OpenXML document bytes before transfer.
//!
//! Base64 and encoded-byte budgets are checked by callers. Image decoding
//! bounds pixels and allocations; Office validation reads only the declared
//! content types and main part under a fixed decompression limit.

use quick_xml::{events::Event, Reader};
use std::{
    io::{BufRead, Cursor, Read},
    num::NonZeroU64,
};
use zip::ZipArchive;

const MAX_OFFICE_XML_BYTES: u64 = 20_000_000;
const MAX_DECODE_BYTES: usize = 32 * 1024 * 1024;
const MAX_IMAGE_EDGE: u32 = 8192;

fn office_xml_is_well_formed(bytes: &[u8], expected_root: &[u8]) -> bool {
    let mut reader = Reader::from_reader(bytes);
    let mut root = false;
    loop {
        match reader.read_event() {
            Ok(Event::Start(element) | Event::Empty(element)) if !root => {
                root = element.local_name().as_ref()
                    == std::str::from_utf8(expected_root).unwrap_or("");
                if !root {
                    return false;
                }
            }
            Ok(Event::Eof) => return root,
            Ok(_) => {}
            Err(_) => return false,
        }
    }
}

fn office_content_type_matches(bytes: &[u8], expected: &str, main_type: &str) -> bool {
    let mut reader = Reader::from_reader(bytes);
    let mut root = false;
    let mut matching_override = false;
    loop {
        match reader.read_event() {
            Ok(Event::Start(element) | Event::Empty(element)) if !root => {
                root = element.local_name().as_ref() == "Types";
                if !root {
                    return false;
                }
            }
            Ok(Event::Start(element) | Event::Empty(element)) if root => {
                if element.local_name().as_ref() != "Override" {
                    continue;
                }
                let mut part_name = None;
                let mut content_type = None;
                for attribute in element.attributes() {
                    let Ok(attribute) = attribute else {
                        return false;
                    };
                    match attribute.key.as_ref() {
                        "PartName" => part_name = Some(attribute.value.into_owned()),
                        "ContentType" => content_type = Some(attribute.value.into_owned()),
                        _ => {}
                    }
                }
                matching_override |= part_name.as_deref() == Some(expected)
                    && content_type.as_deref() == Some(main_type);
            }
            Ok(Event::Eof) => return root && matching_override,
            Ok(_) => {}
            Err(_) => return false,
        }
    }
}

fn zip_entry_bytes(archive: &mut ZipArchive<Cursor<&[u8]>>, name: &str) -> Option<Vec<u8>> {
    let mut entry = archive.by_name(name).ok()?;
    if entry.is_dir() || entry.size() > MAX_OFFICE_XML_BYTES {
        return None;
    }
    let mut contents = Vec::new();
    entry
        .by_ref()
        .take(MAX_OFFICE_XML_BYTES + 1)
        .read_to_end(&mut contents)
        .ok()?;
    if contents.is_empty() || contents.len() as u64 > MAX_OFFICE_XML_BYTES {
        return None;
    }
    Some(contents)
}

pub fn valid_office_archive(mime: &str, bytes: &[u8]) -> bool {
    let (expected, main_type, root) = match mime {
        "application/vnd.openxmlformats-officedocument.wordprocessingml.document" => (
            "word/document.xml",
            "application/vnd.openxmlformats-officedocument.wordprocessingml.document.main+xml",
            b"document".as_slice(),
        ),
        "application/vnd.openxmlformats-officedocument.spreadsheetml.sheet" => (
            "xl/workbook.xml",
            "application/vnd.openxmlformats-officedocument.spreadsheetml.sheet.main+xml",
            b"workbook".as_slice(),
        ),
        "application/vnd.openxmlformats-officedocument.presentationml.presentation" => (
            "ppt/presentation.xml",
            "application/vnd.openxmlformats-officedocument.presentationml.presentation.main+xml",
            b"presentation".as_slice(),
        ),
        _ => return false,
    };
    if !bytes.starts_with(b"PK\x03\x04") {
        return false;
    }
    let Ok(mut archive) = ZipArchive::new(Cursor::new(bytes)) else {
        return false;
    };
    if archive.len() > 10_000 {
        return false;
    }
    let Some(content_types) = zip_entry_bytes(&mut archive, "[Content_Types].xml") else {
        return false;
    };
    if !office_content_type_matches(&content_types, &format!("/{expected}"), main_type) {
        return false;
    }
    zip_entry_bytes(&mut archive, expected)
        .is_some_and(|body| office_xml_is_well_formed(&body, root))
}

fn bounded_image_size(width: u32, height: u32, channels: usize) -> Option<usize> {
    if width == 0 || height == 0 || width > MAX_IMAGE_EDGE || height > MAX_IMAGE_EDGE {
        return None;
    }
    usize::try_from(width)
        .ok()?
        .checked_mul(usize::try_from(height).ok()?)?
        .checked_mul(channels)
        .filter(|&size| size <= MAX_DECODE_BYTES)
}

pub fn valid_image(mime: &str, bytes: &[u8]) -> bool {
    if !signature_matches(mime, bytes) {
        return false;
    }
    match mime {
        "image/png" => valid_png(bytes),
        "image/jpeg" => valid_jpeg(bytes),
        "image/gif" => valid_gif(bytes),
        "image/webp" => valid_webp(bytes),
        _ => false,
    }
}

// Check the declared MIME against the container before decoding. The deeper
// checks below then consume the complete payload, including compressed pixels.
fn signature_matches(mime: &str, bytes: &[u8]) -> bool {
    match mime {
        "image/png" => {
            bytes.len() >= 33
                && bytes.starts_with(b"\x89PNG\r\n\x1a\n")
                && bytes.get(8..12) == Some(&[0, 0, 0, 13])
                && bytes.get(12..16) == Some(b"IHDR")
        }
        "image/jpeg" => {
            bytes.len() >= 6
                && bytes.starts_with(&[0xff, 0xd8, 0xff])
                && bytes.ends_with(&[0xff, 0xd9])
        }
        "image/gif" => {
            bytes.len() >= 14
                && (bytes.starts_with(b"GIF87a") || bytes.starts_with(b"GIF89a"))
                && bytes.last() == Some(&0x3b)
        }
        "image/webp" => {
            if bytes.len() < 20 || !bytes.starts_with(b"RIFF") || bytes.get(8..12) != Some(b"WEBP")
            {
                return false;
            }
            let riff_size = u32::from_le_bytes(bytes[4..8].try_into().expect("length checked"));
            let chunk_size = u32::from_le_bytes(bytes[16..20].try_into().expect("length checked"));
            matches!(bytes.get(12..16), Some(b"VP8 " | b"VP8L" | b"VP8X"))
                && usize::try_from(riff_size)
                    .ok()
                    .and_then(|size| size.checked_add(8))
                    == Some(bytes.len())
                && usize::try_from(chunk_size).is_ok_and(|size| size <= bytes.len() - 20)
        }
        _ => false,
    }
}

// The PNG decoder stops at IEND. Verify chunk boundaries and require IEND to
// end the supplied bytes so trailing data cannot be silently ignored.
fn valid_png_chunks(bytes: &[u8]) -> bool {
    let mut offset = 8_usize;
    let mut first = true;
    while offset < bytes.len() {
        let Some(header) = bytes.get(offset..offset + 8) else {
            return false;
        };
        let size =
            u32::from_be_bytes(header[..4].try_into().expect("four-byte chunk size")) as usize;
        let kind = &header[4..8];
        if first && (kind != b"IHDR" || size != 13) {
            return false;
        }
        let Some(end) = offset
            .checked_add(12)
            .and_then(|start| start.checked_add(size))
        else {
            return false;
        };
        if end > bytes.len() {
            return false;
        }
        if kind == b"IEND" {
            return size == 0 && end == bytes.len();
        }
        offset = end;
        first = false;
    }
    false
}

// png validates every chunk and CRC. Refuse APNG because this path decodes a
// single frame and therefore could not validate later compressed frames.
fn valid_png(bytes: &[u8]) -> bool {
    if !valid_png_chunks(bytes) {
        return false;
    }
    let decoder = png::Decoder::new_with_limits(
        Cursor::new(bytes),
        png::Limits {
            bytes: MAX_DECODE_BYTES,
        },
    );
    let Ok(mut reader) = decoder.read_info() else {
        return false;
    };
    if reader.info().animation_control.is_some()
        || bounded_image_size(reader.info().width, reader.info().height, 4).is_none()
    {
        return false;
    }
    let Some(output_size) = reader.output_buffer_size() else {
        return false;
    };
    if output_size > MAX_DECODE_BYTES {
        return false;
    }
    let mut output = vec![0_u8; output_size];
    reader.next_frame(&mut output).is_ok() && reader.finish().is_ok()
}

// Some JPEG decoders return pixels even when a scan is empty. Require entropy
// bytes in every scan, valid segment boundaries, and an EOI at the true end.
fn valid_jpeg_marker_stream(bytes: &[u8]) -> bool {
    let mut pos = 2_usize;
    let mut scans = 0_usize;
    loop {
        if bytes.get(pos) != Some(&0xff) {
            return false;
        }
        while bytes.get(pos) == Some(&0xff) {
            pos += 1;
        }
        let Some(&marker) = bytes.get(pos) else {
            return false;
        };
        pos += 1;
        match marker {
            0xd9 => return scans > 0 && pos == bytes.len(),
            0x00 | 0x01 | 0xd0..=0xd8 => return false,
            _ => {}
        }
        let Some(length_bytes) = bytes.get(pos..pos + 2) else {
            return false;
        };
        let length = usize::from(u16::from_be_bytes(
            length_bytes.try_into().expect("two-byte segment length"),
        ));
        let Some(end) = pos.checked_add(length) else {
            return false;
        };
        if length < 2 || end > bytes.len() {
            return false;
        }
        pos = end;
        if marker != 0xda {
            continue;
        }
        scans += 1;
        let mut entropy_bytes = 0_usize;
        while let Some(&byte) = bytes.get(pos) {
            if byte != 0xff {
                entropy_bytes += 1;
                pos += 1;
                continue;
            }
            let marker_start = pos;
            while bytes.get(pos) == Some(&0xff) {
                pos += 1;
            }
            let Some(&next) = bytes.get(pos) else {
                return false;
            };
            match next {
                0x00 => {
                    entropy_bytes += 1;
                    pos += 1;
                }
                0xd0..=0xd7 => pos += 1,
                _ => {
                    pos = marker_start;
                    break;
                }
            }
        }
        if entropy_bytes == 0 {
            return false;
        }
    }
}

fn valid_jpeg(bytes: &[u8]) -> bool {
    if !valid_jpeg_marker_stream(bytes) {
        return false;
    }
    let mut decoder = jpeg_decoder::Decoder::new(Cursor::new(bytes));
    decoder.set_max_decoding_buffer_size(MAX_DECODE_BYTES);
    if decoder.read_info().is_err() {
        return false;
    }
    let Some(info) = decoder.info() else {
        return false;
    };
    if bounded_image_size(u32::from(info.width), u32::from(info.height), 4).is_none() {
        return false;
    }
    decoder
        .decode()
        .is_ok_and(|output| !output.is_empty() && output.len() <= MAX_DECODE_BYTES)
}

fn valid_gif(bytes: &[u8]) -> bool {
    let width = u32::from(u16::from_le_bytes([bytes[6], bytes[7]]));
    let height = u32::from(u16::from_le_bytes([bytes[8], bytes[9]]));
    if bounded_image_size(width, height, 4).is_none() {
        return false;
    }
    let mut options = gif::DecodeOptions::new();
    options.set_color_output(gif::ColorOutput::RGBA);
    options.set_memory_limit(gif::MemoryLimit::Bytes(
        NonZeroU64::new(MAX_DECODE_BYTES as u64).expect("positive decoder budget"),
    ));
    options.check_frame_consistency(true);
    options.check_lzw_end_code(true);
    let Ok(mut decoder) = options.read_info(Cursor::new(bytes)) else {
        return false;
    };
    if !matches!(decoder.read_next_frame(), Ok(Some(_)))
        || !matches!(decoder.read_next_frame(), Ok(None))
    {
        return false;
    }
    decoder
        .into_inner()
        .fill_buf()
        .is_ok_and(|remaining| remaining.is_empty())
}

// The WebP decoder can seek directly to the image chunk. Check all RIFF chunk
// boundaries and padding first so it cannot skip truncated trailing data.
fn valid_webp_chunks(bytes: &[u8]) -> bool {
    let mut offset = 12_usize;
    while offset < bytes.len() {
        let Some(size_bytes) = bytes.get(offset + 4..offset + 8) else {
            return false;
        };
        let size =
            u32::from_le_bytes(size_bytes.try_into().expect("four-byte chunk size")) as usize;
        let Some(payload_end) = offset
            .checked_add(8)
            .and_then(|start| start.checked_add(size))
        else {
            return false;
        };
        let Some(chunk_end) = payload_end.checked_add(size & 1) else {
            return false;
        };
        if chunk_end > bytes.len() || (size & 1 == 1 && bytes[payload_end] != 0) {
            return false;
        }
        offset = chunk_end;
    }
    offset == bytes.len()
}

fn valid_webp(bytes: &[u8]) -> bool {
    if !valid_webp_chunks(bytes) {
        return false;
    }
    let Ok(mut decoder) = image_webp::WebPDecoder::new(Cursor::new(bytes)) else {
        return false;
    };
    if decoder.is_animated() {
        return false;
    }
    let (width, height) = decoder.dimensions();
    let channels = if decoder.has_alpha() { 4 } else { 3 };
    let Some(output_size) = bounded_image_size(width, height, channels) else {
        return false;
    };
    if decoder.output_buffer_size() != Some(output_size) {
        return false;
    }
    decoder.set_memory_limit(MAX_DECODE_BYTES);
    let mut output = vec![0_u8; output_size];
    decoder.read_image(&mut output).is_ok()
}

#[cfg(test)]
mod tests {
    use super::valid_image;
    use base64::{engine::general_purpose::STANDARD, Engine as _};

    #[test]
    fn png_requires_complete_decodable_image() {
        const PIXEL: &str = "iVBORw0KGgoAAAANSUhEUgAAAAEAAAABCAYAAAAfFcSJAAAADUlEQVR4nGP4z8DwHwAFAAH/iZk9HQAAAABJRU5ErkJggg==";
        let bytes = STANDARD.decode(PIXEL).expect("synthetic PNG fixture");
        assert!(valid_image("image/png", &bytes));
        assert!(!valid_image("image/png", &bytes[..8]));
        assert!(!valid_image("image/png", &bytes[..bytes.len() - 1]));
        let mut corrupt = bytes.clone();
        let crc_offset = corrupt.len() - 8;
        corrupt[crc_offset] ^= 1;
        assert!(!valid_image("image/png", &corrupt));
    }
}
