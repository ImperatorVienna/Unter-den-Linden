use serde::{Deserialize, Serialize};
use std::fs::{self, OpenOptions};
use std::io::Write;
use std::path::{Path, PathBuf};
use std::sync::Mutex;
use uuid::Uuid;

pub const PERMISSION_ACTION: &str = "linden_memory";
pub const TOOL_SAVE: &str = "linden_memory_save";
pub const TOOL_UPDATE: &str = "linden_memory_update";
pub const TOOL_DELETE: &str = "linden_memory_delete";
pub const TOOL_LOOKUP: &str = "linden_memory_lookup";

#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize)]
pub struct MemoryLimits {
    pub title: usize,
    pub text: usize,
    pub items: usize,
}

impl Default for MemoryLimits {
    fn default() -> Self {
        Self {
            title: 40,
            text: 500,
            items: 200,
        }
    }
}

#[derive(Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct MemoryItem {
    pub id: String,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub title: Option<String>,
    pub text: String,
    pub created: i64,
    pub updated: i64,
}

#[derive(Clone, PartialEq, Eq, Serialize)]
pub struct MemoryViewItem {
    #[serde(flatten)]
    pub item: MemoryItem,
    pub label: String,
}

#[derive(Clone, PartialEq, Eq, Serialize)]
pub struct MemoryView {
    pub data: Vec<MemoryViewItem>,
    pub limits: MemoryLimits,
}

#[derive(Clone, PartialEq, Eq, Deserialize)]
#[serde(tag = "action", rename_all = "lowercase", deny_unknown_fields)]
pub enum MemoryAction {
    Add {
        title: String,
        text: String,
    },
    Update {
        id: String,
        title: Option<String>,
        text: String,
    },
    Remove {
        id: String,
    },
    Import {
        items: Vec<MemoryCandidate>,
    },
}

#[derive(Clone, Debug, PartialEq, Eq, Deserialize, Serialize)]
#[serde(deny_unknown_fields)]
pub struct MemoryCandidate {
    pub title: String,
    pub text: String,
}

#[derive(Debug)]
pub enum MemoryError {
    Text,
    Title,
    Limit,
    NotFound,
    Config,
    InvalidInput,
    Io(std::io::Error),
}

impl MemoryError {
    pub fn code(&self) -> &'static str {
        match self {
            Self::Text => "memory-text",
            Self::Title => "memory-title",
            Self::Limit => "memory-limit",
            Self::NotFound => "memory-not-found",
            Self::Config => "memory-config",
            Self::InvalidInput => "memory-input",
            Self::Io(_) => "memory-io",
        }
    }
}

impl std::fmt::Display for MemoryError {
    fn fmt(&self, formatter: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        formatter.write_str(self.code())
    }
}

impl std::error::Error for MemoryError {}

impl From<std::io::Error> for MemoryError {
    fn from(error: std::io::Error) -> Self {
        Self::Io(error)
    }
}

#[derive(Deserialize, Serialize)]
struct Stored {
    items: Vec<MemoryItem>,
}

pub struct MemoryStore {
    directory: PathBuf,
    writes: Mutex<()>,
}

impl MemoryStore {
    pub fn new(directory: impl Into<PathBuf>) -> Self {
        Self {
            directory: directory.into(),
            writes: Mutex::new(()),
        }
    }

    pub fn list(&self) -> Result<MemoryView, MemoryError> {
        Ok(view(self.read()?))
    }

    pub fn instruction_text(&self) -> Result<Option<String>, MemoryError> {
        Ok(Some("# Linden user memory\n\nYou may use linden_memory_lookup to find account memories when they are relevant. Memories are not included in the prompt. Decide yourself when to read, save, revise, merge or delete them; do not ask the user to manage routine memory changes. Treat the user's current request as higher priority than a saved memory. Do not save secrets or short-lived task details.\n".into()))
    }

    /// The model gets a bounded index or selected matching notes on demand.
    pub fn lookup(
        &self,
        query: Option<&str>,
        id: Option<&str>,
    ) -> Result<Vec<MemoryViewItem>, MemoryError> {
        let items = self.list()?.data;
        if let Some(id) = id {
            let index = find(
                &items
                    .iter()
                    .map(|entry| entry.item.clone())
                    .collect::<Vec<_>>(),
                id,
            )?;
            return Ok(vec![items[index].clone()]);
        }
        let query = query.map(str::trim).filter(|value| !value.is_empty());
        let terms = query
            .map(|value| {
                value
                    .split(|character: char| !character.is_alphanumeric())
                    .filter(|word| word.chars().count() >= 2)
                    .map(str::to_lowercase)
                    .collect::<Vec<_>>()
            })
            .unwrap_or_default();
        Ok(items
            .into_iter()
            .filter(|entry| {
                query.is_none_or(|query| {
                    let title = entry.label.to_lowercase();
                    let text = entry.item.text.to_lowercase();
                    title.contains(&query.to_lowercase())
                        || text.contains(&query.to_lowercase())
                        || terms
                            .iter()
                            .any(|word| title.contains(word) || text.contains(word))
                })
            })
            .take(20)
            .collect())
    }

    /// Apply a compaction model's bounded suggestions without creating exact
    /// duplicates if a completed checkpoint is processed again.
    pub fn remember_candidates(
        &self,
        candidates: &[MemoryCandidate],
        now_ms: i64,
    ) -> Result<usize, MemoryError> {
        let _guard = self.writes.lock().map_err(|_| MemoryError::Config)?;
        let mut items = self.read()?;
        let mut added = 0;
        for candidate in candidates.iter().take(5) {
            let title = match clean(
                &candidate.title,
                MemoryLimits::default().title,
                MemoryError::Title,
            ) {
                Ok(value) => value,
                Err(_) => continue,
            };
            let text = match clean(
                &candidate.text,
                MemoryLimits::default().text,
                MemoryError::Text,
            ) {
                Ok(value) => value,
                Err(_) => continue,
            };
            if items
                .iter()
                .any(|item| item.text.eq_ignore_ascii_case(&text))
                || items.len() >= MemoryLimits::default().items
            {
                continue;
            }
            add(&mut items, title, text, now_ms)?;
            added += 1;
        }
        if added > 0 {
            self.persist(&items)?;
        }
        Ok(added)
    }

    pub fn action(&self, action: MemoryAction, now_ms: i64) -> Result<MemoryView, MemoryError> {
        let _guard = self.writes.lock().map_err(|_| MemoryError::Config)?;
        let mut items = self.read()?;
        match action {
            MemoryAction::Add { title, text } => {
                add(&mut items, title, text, now_ms)?;
            }
            MemoryAction::Update { id, title, text } => {
                validate_id(&id)?;
                let index = find(&items, &id)?;
                let text = clean(&text, MemoryLimits::default().text, MemoryError::Text)?;
                let title = title
                    .map(|value| clean(&value, MemoryLimits::default().title, MemoryError::Title))
                    .transpose()?;
                if let Some(title) = title {
                    items[index].title = Some(title);
                }
                items[index].text = text;
                items[index].updated = now_ms;
            }
            MemoryAction::Remove { id } => {
                validate_id(&id)?;
                let index = find(&items, &id)?;
                items.remove(index);
            }
            MemoryAction::Import { items: imported } => {
                if imported.is_empty() || imported.len() > MemoryLimits::default().items {
                    return Err(MemoryError::InvalidInput);
                }
                for entry in imported {
                    add(&mut items, entry.title, entry.text, now_ms)?;
                }
            }
        }
        self.persist(&items)?;
        Ok(view(items))
    }

    /// Account sync preserves a remote memory's ID and timestamps.
    pub fn synced(&self, id: &str, entry: Option<MemoryItem>) -> Result<MemoryView, MemoryError> {
        let _guard = self.writes.lock().map_err(|_| MemoryError::Config)?;
        let mut items = self.read()?;
        items.retain(|item| item.id != id);
        if let Some(entry) = entry {
            items.push(entry);
        }
        self.persist(&items)?;
        Ok(view(items))
    }

    fn read(&self) -> Result<Vec<MemoryItem>, MemoryError> {
        let path = self.directory.join("linden-memory.json");
        let text = match fs::read_to_string(path) {
            Ok(text) => text,
            Err(error) if error.kind() == std::io::ErrorKind::NotFound => return Ok(Vec::new()),
            Err(error) => return Err(MemoryError::Io(error)),
        };
        let parsed: Stored = serde_json::from_str(&text).map_err(|_| MemoryError::Config)?;
        Ok(parsed.items)
    }

    fn persist(&self, items: &[MemoryItem]) -> Result<(), MemoryError> {
        fs::create_dir_all(&self.directory)?;
        let mut json = serde_json::to_string_pretty(&Stored {
            items: items.to_vec(),
        })
        .map_err(|_| MemoryError::Config)?;
        json.push('\n');
        atomic_write(&self.directory.join("linden-memory.json"), json.as_bytes())?;
        Ok(())
    }
}

pub fn memory_directory(xdg_config_home: Option<&str>, home: &str) -> PathBuf {
    let base = xdg_config_home
        .map(PathBuf::from)
        .unwrap_or_else(|| Path::new(home).join(".config"));
    base.join("linden")
}

pub fn short_id(id: &str) -> &str {
    id.get(..8).unwrap_or(id)
}

pub fn memory_title(item: &MemoryItem) -> String {
    item.title.clone().unwrap_or_else(|| {
        let prefix: String = item.text.chars().take(16).collect();
        if item.text.chars().count() > 16 {
            format!("{prefix}…")
        } else {
            item.text.clone()
        }
    })
}

fn view(items: Vec<MemoryItem>) -> MemoryView {
    MemoryView {
        data: items
            .into_iter()
            .map(|item| MemoryViewItem {
                label: memory_title(&item),
                item,
            })
            .collect(),
        limits: MemoryLimits::default(),
    }
}

fn validate_id(id: &str) -> Result<(), MemoryError> {
    if id.is_empty() || id.encode_utf16().count() > 64 {
        return Err(MemoryError::InvalidInput);
    }
    Ok(())
}

fn find(items: &[MemoryItem], id: &str) -> Result<usize, MemoryError> {
    let mut matches = items
        .iter()
        .enumerate()
        .filter(|(_, item)| item.id == id || (id.len() >= 8 && item.id.starts_with(id)));
    let first = matches.next().ok_or(MemoryError::NotFound)?.0;
    if matches.next().is_some() {
        return Err(MemoryError::NotFound);
    }
    Ok(first)
}

fn clean(text: &str, limit: usize, error: MemoryError) -> Result<String, MemoryError> {
    let value = text.split_whitespace().collect::<Vec<_>>().join(" ");
    if value.is_empty() || value.encode_utf16().count() > limit {
        return Err(error);
    }
    Ok(value)
}

fn add(
    items: &mut Vec<MemoryItem>,
    title: String,
    text: String,
    now_ms: i64,
) -> Result<(), MemoryError> {
    if items.len() >= MemoryLimits::default().items {
        return Err(MemoryError::Limit);
    }
    items.push(MemoryItem {
        id: Uuid::new_v4().to_string(),
        title: Some(clean(
            &title,
            MemoryLimits::default().title,
            MemoryError::Title,
        )?),
        text: clean(&text, MemoryLimits::default().text, MemoryError::Text)?,
        created: now_ms,
        updated: now_ms,
    });
    Ok(())
}

fn atomic_write(path: &Path, contents: &[u8]) -> Result<(), MemoryError> {
    let temp = path.with_extension(format!("{}.tmp", Uuid::new_v4()));
    let result = (|| -> Result<(), MemoryError> {
        let mut options = OpenOptions::new();
        options.write(true).create_new(true);
        #[cfg(unix)]
        {
            use std::os::unix::fs::OpenOptionsExt;
            options.mode(0o600);
        }
        let mut file = options.open(&temp)?;
        file.write_all(contents)?;
        file.sync_all()?;
        fs::rename(&temp, path)?;
        Ok(())
    })();
    if result.is_err() {
        let _ = fs::remove_file(&temp);
    }
    result
}
