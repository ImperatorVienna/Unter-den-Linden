//! Image OCR adapter. The core renders PDF pages; the host supplies Tesseract and language data.
use crate::{DocumentError, Result};
use std::io::{Read, Write};
use std::path::PathBuf;
use std::process::{Command, Stdio};
use std::time::{Duration, Instant};

pub(crate) fn require_component(language: &str) -> Result<(PathBuf, PathBuf, String)> {
    if language != "auto" && (!valid_language_code(language) || ["osd", "equ"].contains(&language))
    {
        return Err(DocumentError::new("invalid-request"));
    }
    let binary = std::env::var_os("LINDEN_TESSERACT_BIN")
        .map(PathBuf::from)
        .ok_or(DocumentError::new("ocr-unavailable"))?;
    let data = std::env::var_os("LINDEN_TESSDATA_DIR")
        .map(PathBuf::from)
        .ok_or(DocumentError::new("ocr-unavailable"))?;
    if !binary.is_file() {
        return Err(DocumentError::new("ocr-unavailable"));
    }
    let selected = if language == "auto" {
        let mut available = std::fs::read_dir(&data)
            .map_err(|_| DocumentError::new("ocr-unavailable"))?
            .filter_map(|entry| entry.ok())
            .filter(|entry| entry.path().is_file())
            .filter_map(|entry| {
                entry
                    .file_name()
                    .into_string()
                    .ok()
                    .and_then(|name| name.strip_suffix(".traineddata").map(str::to_owned))
            })
            .filter(|code| code != "osd" && code != "equ")
            .filter(|code| valid_language_code(code))
            .collect::<Vec<_>>();
        available.sort();
        available.join("+")
    } else if data.join(format!("{language}.traineddata")).is_file() {
        language.to_owned()
    } else {
        String::new()
    };
    if selected.is_empty() {
        return Err(DocumentError::new("ocr-unavailable"));
    }
    Ok((binary, data, selected))
}

fn valid_language_code(code: &str) -> bool {
    code.len() <= 24
        && code.starts_with(|character: char| character.is_ascii_lowercase())
        && code
            .bytes()
            .all(|byte| byte.is_ascii_lowercase() || byte.is_ascii_digit() || byte == b'_')
}

pub(crate) fn recognize_image(
    png: &[u8],
    language: &str,
    mut check_cancelled: impl FnMut() -> Result<()>,
) -> Result<String> {
    check_cancelled()?;
    let (binary, data, selected) = require_component(language)?;
    let mut command = Command::new(binary);
    command
        .args(["stdin", "stdout", "-l", &selected, "--tessdata-dir"])
        .arg(data);
    command.env_clear();
    for name in [
        "PATH",
        "LANG",
        "LC_ALL",
        "LD_LIBRARY_PATH",
        "DYLD_LIBRARY_PATH",
        "SystemRoot",
        "WINDIR",
        "TMPDIR",
        "TEMP",
        "TMP",
    ] {
        if let Some(value) = std::env::var_os(name) {
            command.env(name, value);
        }
    }
    let mut child = command
        .stdin(Stdio::piped())
        .stdout(Stdio::piped())
        .stderr(Stdio::null())
        .spawn()
        .map_err(|_| DocumentError::new("ocr-unavailable"))?;
    let mut stdout = child
        .stdout
        .take()
        .ok_or(DocumentError::new("ocr-failed"))?;
    let output = std::thread::spawn(move || {
        let mut bytes = Vec::new();
        stdout.read_to_end(&mut bytes).map(|_| bytes)
    });
    if child
        .stdin
        .take()
        .ok_or(DocumentError::new("ocr-failed"))?
        .write_all(png)
        .is_err()
    {
        let _ = child.kill();
        let _ = child.wait();
        let _ = output.join();
        return Err(DocumentError::new("ocr-failed"));
    }
    let deadline = Instant::now() + Duration::from_secs(60);
    let status = loop {
        if let Err(error) = check_cancelled() {
            let _ = child.kill();
            let _ = child.wait();
            let _ = output.join();
            return Err(error);
        }
        match child.try_wait() {
            Ok(Some(status)) => break status,
            Ok(None) if Instant::now() < deadline => std::thread::sleep(Duration::from_millis(20)),
            _ => {
                let _ = child.kill();
                let _ = child.wait();
                let _ = output.join();
                return Err(DocumentError::new("ocr-failed"));
            }
        }
    };
    if !status.success() {
        let _ = output.join();
        return Err(DocumentError::new("ocr-failed"));
    }
    let bytes = output
        .join()
        .map_err(|_| DocumentError::new("ocr-failed"))?
        .map_err(|_| DocumentError::new("ocr-failed"))?;
    let text = String::from_utf8(bytes).map_err(|_| DocumentError::new("ocr-failed"))?;
    if text.trim().is_empty() {
        return Err(DocumentError::new("ocr-empty"));
    }
    Ok(text)
}
