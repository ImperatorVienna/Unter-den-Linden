use crate::store::MemoryCandidate;
use chrono::NaiveDateTime;
use regex::{Captures, Regex};
use std::sync::LazyLock;

static LIST: LazyLock<Regex> =
    LazyLock::new(|| Regex::new(r"^\s{0,3}(?:[-*+•]|\d{1,3}[.)])\s+(.*)$").unwrap());
static HEADING: LazyLock<Regex> =
    LazyLock::new(|| Regex::new(r"^\s{0,3}(#{1,6})\s+(.*?)\s*#*\s*$").unwrap());
static ASCII_TITLE: LazyLock<Regex> = LazyLock::new(|| {
    Regex::new(r"^\s*(?:\*\*|__)?([^:：*_]{1,40}?)(?:\*\*|__)?\s*:\s+(.+)$").unwrap()
});
static FULL_TITLE: LazyLock<Regex> = LazyLock::new(|| {
    Regex::new(r"^\s*(?:\*\*|__)?([^:：*_]{1,40}?)(?:\*\*|__)?\s*：\s*(.+)$").unwrap()
});
static LINK: LazyLock<Regex> = LazyLock::new(|| Regex::new(r"\[([^\]]*)\]\([^)]*\)").unwrap());
static FRONT: LazyLock<Regex> =
    LazyLock::new(|| Regex::new(r"(?s)^---\n(.*?)\n---\n?(.*)$").unwrap());
static FIELD: LazyLock<Regex> = LazyLock::new(|| Regex::new(r"^([A-Za-z_-]+):\s*(.*)$").unwrap());
static BLANK: LazyLock<Regex> = LazyLock::new(|| Regex::new(r"\n\s*\n").unwrap());

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum SplitMode {
    Auto,
    Headings,
    List,
    Paragraphs,
    Lines,
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct MemoryParseResult {
    pub mode: &'static str,
    pub items: Vec<MemoryCandidate>,
}

pub fn memory_markdown(items: &[MemoryCandidate], exported: NaiveDateTime) -> String {
    let mut lines = vec![
        "# Unter den Linden memories".to_string(),
        String::new(),
        format!(
            "Exported: {}. Each item is one memory: a short title, a colon, then the memory.",
            exported.format("%Y-%m-%d %H:%M")
        ),
        String::new(),
    ];
    lines.extend(
        items
            .iter()
            .map(|item| format!("- {}: {}", item.title, item.text)),
    );
    lines.push(String::new());
    lines.join("\n")
}

pub fn parse_memories(input: &str, mode: SplitMode) -> MemoryParseResult {
    let normalized = input
        .trim_start_matches('\u{feff}')
        .replace("\r\n", "\n")
        .replace('\r', "\n");
    if mode == SplitMode::Auto {
        if let Some(front) = FRONT.captures(&normalized) {
            return MemoryParseResult {
                mode: "frontmatter",
                items: front_matter(&front[1], &front[2]),
            };
        }
    }
    let lines: Vec<&str> = normalized.split('\n').collect();
    let used = if mode == SplitMode::Auto {
        detect(&lines, &normalized)
    } else {
        mode
    };
    let raw = match used {
        SplitMode::Headings => by_headings(&lines),
        SplitMode::List => by_list(&lines),
        SplitMode::Paragraphs => by_paragraphs(&normalized),
        SplitMode::Lines | SplitMode::Auto => by_lines(&lines),
    };
    let items = raw
        .into_iter()
        .map(|item| candidate(item.title.as_deref(), &item.text))
        .filter(|item| !item.text.is_empty())
        .collect();
    let mode = match used {
        SplitMode::Headings => "headings",
        SplitMode::List => "list",
        SplitMode::Paragraphs => "paragraphs",
        SplitMode::Lines | SplitMode::Auto => "lines",
    };
    MemoryParseResult { mode, items }
}

#[derive(Clone)]
struct RawCandidate {
    title: Option<String>,
    text: String,
}

fn detect(lines: &[&str], text: &str) -> SplitMode {
    if lines.iter().any(|line| {
        HEADING
            .captures(line)
            .is_some_and(|capture| capture[1].len() >= 2)
    }) {
        return SplitMode::Headings;
    }
    if lines.iter().any(|line| LIST.is_match(line)) {
        return SplitMode::List;
    }
    if BLANK.is_match(text.trim()) {
        SplitMode::Paragraphs
    } else {
        SplitMode::Lines
    }
}

fn by_headings(lines: &[&str]) -> Vec<RawCandidate> {
    let mut sections: Vec<(Option<String>, Vec<&str>)> = vec![(None, Vec::new())];
    for line in lines {
        if let Some(heading) = HEADING.captures(line) {
            if heading[1].len() >= 2 {
                sections.push((Some(heading[2].to_string()), Vec::new()));
            }
        } else {
            sections.last_mut().expect("initial section").1.push(line);
        }
    }
    let mut result = Vec::new();
    for (title, body) in sections {
        let listed = by_list(&body);
        if listed.is_empty() {
            if let Some(title) = title {
                result.push(RawCandidate {
                    title: Some(title),
                    text: body.join(" "),
                });
            }
        } else {
            for mut item in listed {
                if item.title.is_none() {
                    item.title = title.clone();
                }
                result.push(item);
            }
        }
    }
    result
}

fn by_list(lines: &[&str]) -> Vec<RawCandidate> {
    let mut items: Vec<Vec<String>> = Vec::new();
    let mut open = false;
    let mut blank = false;
    for line in lines {
        if let Some(item) = LIST.captures(line) {
            items.push(vec![item[1].to_string()]);
            open = true;
            blank = false;
        } else if line.trim().is_empty() {
            blank = true;
        } else if open
            && !HEADING.is_match(line)
            && (!blank || line.chars().next().is_some_and(char::is_whitespace))
        {
            items
                .last_mut()
                .expect("open item")
                .push(line.trim().to_string());
            blank = false;
        } else {
            open = false;
        }
    }
    items
        .into_iter()
        .map(|parts| titled(&parts.join(" ")))
        .collect()
}

fn by_paragraphs(text: &str) -> Vec<RawCandidate> {
    BLANK
        .split(text)
        .map(|block| {
            let value = block
                .lines()
                .filter(|line| !HEADING.is_match(line))
                .map(|line| LIST.replace(line, "$1").to_string())
                .collect::<Vec<_>>()
                .join(" ");
            titled(&value)
        })
        .collect()
}

fn by_lines(lines: &[&str]) -> Vec<RawCandidate> {
    lines
        .iter()
        .filter(|line| !line.trim().is_empty() && !HEADING.is_match(line))
        .map(|line| titled(&LIST.replace(line, "$1")))
        .collect()
}

fn front_matter(head: &str, body: &str) -> Vec<MemoryCandidate> {
    let mut name = None;
    let mut title = None;
    let mut description = None;
    for line in head.lines() {
        if let Some(field) = FIELD.captures(line) {
            let value = field[2].trim_matches(['"', '\'']).to_string();
            match field[1].to_ascii_lowercase().as_str() {
                "name" => name = Some(value),
                "title" => title = Some(value),
                "description" => description = Some(value),
                _ => (),
            }
        }
    }
    let text = body
        .lines()
        .filter(|line| !HEADING.is_match(line))
        .collect::<Vec<_>>()
        .join(" ");
    let text = if text.trim().is_empty() {
        description.unwrap_or_default()
    } else {
        text
    };
    vec![candidate(name.or(title).as_deref(), &text)]
}

fn titled(value: &str) -> RawCandidate {
    let capture = FULL_TITLE
        .captures(value)
        .or_else(|| ASCII_TITLE.captures(value));
    match capture {
        Some(capture) => RawCandidate {
            title: Some(capture[1].to_string()),
            text: capture[2].to_string(),
        },
        None => RawCandidate {
            title: None,
            text: value.to_string(),
        },
    }
}

fn candidate(title: Option<&str>, text: &str) -> MemoryCandidate {
    let text = plain(text);
    let title = title
        .map(plain)
        .filter(|value| !value.is_empty())
        .unwrap_or_else(|| derived_title(&text));
    MemoryCandidate { title, text }
}

fn plain(value: &str) -> String {
    LINK.replace_all(value, |capture: &Captures| capture[1].to_string())
        .replace("**", "")
        .replace("__", "")
        .replace('`', "")
        .split_whitespace()
        .collect::<Vec<_>>()
        .join(" ")
}

fn derived_title(text: &str) -> String {
    let mut clause = String::new();
    let mut chars = text.chars().peekable();
    while let Some(ch) = chars.next() {
        if "。．!?！？；;，,".contains(ch)
            || (ch == '.' && chars.peek().is_none_or(|next| next.is_whitespace()))
        {
            break;
        }
        clause.push(ch);
    }
    let value = if clause.trim().is_empty() {
        text
    } else {
        clause.trim()
    };
    let prefix: String = value.chars().take(16).collect();
    if value.chars().count() > 16 {
        format!("{prefix}…")
    } else {
        value.to_string()
    }
}
