//! A conversation's workspace settings: its approval mode, working folders,
//! folders that disappeared, grants the user chose to remember, and its
//! independent copy (Git worktree). They belong to the root session; a
//! subagent always follows its root. The server derives the permission rules
//! from them and this store writes those rules to the root and every
//! descendant in the same transaction, so the tool policies (which read a
//! session's `permissions`) never see a half-applied change.

use crate::{session::get_session, CoreSessionMode, Result, SessionStore, StoreError};
use rusqlite::{params, OptionalExtension, TransactionBehavior};
use serde_json::Value;

/// At most this many working folders, as before the move into the core.
pub const MAX_WORKSPACE_FOLDERS: usize = 32;
const MAX_GRANTS: usize = 512;
const MAX_REMOVED: usize = 64;

#[derive(Clone, Copy, Debug, PartialEq, Eq, Default)]
pub enum ApprovalMode {
    /// Every tool call asks.
    Ask,
    /// Inside the working folders runs; outside folders, host-declared
    /// actions and folder requests ask.
    #[default]
    Auto,
    /// The automatic rules, with whatever they would ask approved once.
    Always,
}

impl ApprovalMode {
    pub const fn as_str(self) -> &'static str {
        match self {
            Self::Ask => "ask",
            Self::Auto => "auto",
            Self::Always => "always",
        }
    }

    pub fn parse(value: &str) -> Option<Self> {
        Some(match value {
            "ask" => Self::Ask,
            "auto" => Self::Auto,
            "always" => Self::Always,
            _ => return None,
        })
    }
}

#[derive(Clone, Debug, PartialEq, Default)]
pub struct SessionWorkspace {
    pub approval_mode: ApprovalMode,
    /// Canonical absolute paths; empty for a conversation without folders.
    pub folders: Vec<String>,
    /// Folders that disappeared, oldest first.
    pub removed: Vec<String>,
    /// Remembered `{action, resource, effect: "allow", registrationID?}` rules.
    pub grants: Vec<Value>,
    /// `{project, directory, root, branch}` of the conversation's worktree.
    pub worktree: Option<Value>,
}

fn json_list(text: &str) -> rusqlite::Result<Vec<String>> {
    serde_json::from_str(text).map_err(|_| rusqlite::Error::InvalidQuery)
}

impl SessionStore {
    /// The root of a session's tree (the session itself for a root).
    pub fn session_root(&self, session_id: &str) -> Result<String> {
        let mut current = session_id.to_owned();
        for _ in 0..64 {
            let session = get_session(&self.conn, &current)?
                .ok_or_else(|| StoreError::NotFound(current.clone()))?;
            match session.parent_id {
                Some(parent) => current = parent,
                None => return Ok(current),
            }
        }
        Err(StoreError::Invalid("session tree is too deep"))
    }

    /// The workspace settings of a session's root, when the root has any.
    pub fn session_workspace(&self, session_id: &str) -> Result<Option<SessionWorkspace>> {
        let root = self.session_root(session_id)?;
        self.conn
            .query_row(
                "SELECT approval_mode,folders_json,removed_json,grants_json,worktree_json
                 FROM linden_session_workspace WHERE session_id=?1",
                [&root],
                |row| {
                    let grants: String = row.get(3)?;
                    let worktree: Option<String> = row.get(4)?;
                    Ok(SessionWorkspace {
                        approval_mode: ApprovalMode::parse(&row.get::<_, String>(0)?)
                            .ok_or(rusqlite::Error::InvalidQuery)?,
                        folders: json_list(&row.get::<_, String>(1)?)?,
                        removed: json_list(&row.get::<_, String>(2)?)?,
                        grants: serde_json::from_str(&grants)
                            .map_err(|_| rusqlite::Error::InvalidQuery)?,
                        worktree: worktree
                            .map(|text| serde_json::from_str(&text))
                            .transpose()
                            .map_err(|_| rusqlite::Error::InvalidQuery)?,
                    })
                },
            )
            .optional()
            .map_err(Into::into)
    }

    /// Saves a root session's workspace settings and writes `rules` as the
    /// permissions of the root and all its descendants, in one transaction.
    pub fn put_session_workspace(
        &mut self,
        root_id: &str,
        workspace: &SessionWorkspace,
        rules: &Value,
        now_ms: i64,
    ) -> Result<()> {
        let tx = self
            .conn
            .transaction_with_behavior(TransactionBehavior::Immediate)?;
        let root =
            get_session(&tx, root_id)?.ok_or_else(|| StoreError::NotFound(root_id.to_owned()))?;
        if root.parent_id.is_some() {
            return Err(StoreError::Invalid(
                "workspace settings belong to the root session",
            ));
        }
        write_workspace(&tx, root_id, workspace, rules, now_ms)?;
        tx.commit()?;
        Ok(())
    }

    /// A session and all its descendants, the session first.
    pub fn session_subtree(&self, session_id: &str) -> Result<Vec<String>> {
        let mut statement = self.conn.prepare(
            "WITH RECURSIVE subtree(id,depth) AS (
               SELECT ?1,0 UNION ALL
               SELECT child.id,depth+1 FROM linden_session child JOIN subtree ON child.parent_id=subtree.id
               WHERE depth<64
             ) SELECT id FROM subtree ORDER BY depth,id",
        )?;
        let rows = statement.query_map([session_id], |row| row.get::<_, String>(0))?;
        rows.collect::<std::result::Result<Vec<_>, _>>()
            .map_err(Into::into)
    }

    /// Root sessions whose working folders include a path inside `directory`
    /// (the directory itself or below it), other than `except`.
    pub fn sessions_with_folder_inside(
        &self,
        directory: &str,
        except: &str,
    ) -> Result<Vec<String>> {
        let mut statement = self.conn.prepare(
            "SELECT session_id,folders_json FROM linden_session_workspace WHERE session_id!=?1",
        )?;
        let rows = statement.query_map([except], |row| {
            Ok((
                row.get::<_, String>(0)?,
                json_list(&row.get::<_, String>(1)?)?,
            ))
        })?;
        let prefix = format!(
            "{}{}",
            directory.trim_end_matches(['/', '\\']),
            std::path::MAIN_SEPARATOR
        );
        let mut found = Vec::new();
        for row in rows {
            let (session, folders) = row?;
            if folders
                .iter()
                .any(|folder| folder == directory || folder.starts_with(&prefix))
            {
                found.push(session);
            }
        }
        Ok(found)
    }
}

/// Writes a root's settings, its tree's permission rules and, for a core
/// tree, its mode: a conversation with working folders works, one without
/// chats. Old-wire sessions and unclassified rows keep no core mode.
pub(crate) fn write_workspace(
    tx: &rusqlite::Transaction<'_>,
    root_id: &str,
    workspace: &SessionWorkspace,
    rules: &Value,
    now_ms: i64,
) -> Result<()> {
    if workspace.folders.len() > MAX_WORKSPACE_FOLDERS
        || workspace.removed.len() > MAX_REMOVED
        || workspace.grants.len() > MAX_GRANTS
    {
        return Err(StoreError::Invalid("too many workspace entries"));
    }
    if !rules.is_array() {
        return Err(StoreError::Invalid("permission rules must be a list"));
    }
    tx.execute(
        "INSERT INTO linden_session_workspace(session_id,approval_mode,folders_json,removed_json,
           grants_json,worktree_json,updated_at_ms) VALUES (?1,?2,?3,?4,?5,?6,?7)
         ON CONFLICT(session_id) DO UPDATE SET approval_mode=excluded.approval_mode,
           folders_json=excluded.folders_json,removed_json=excluded.removed_json,
           grants_json=excluded.grants_json,worktree_json=excluded.worktree_json,
           updated_at_ms=excluded.updated_at_ms",
        params![
            root_id,
            workspace.approval_mode.as_str(),
            serde_json::to_string(&workspace.folders)?,
            serde_json::to_string(&workspace.removed)?,
            serde_json::to_string(&workspace.grants)?,
            workspace
                .worktree
                .as_ref()
                .map(serde_json::to_string)
                .transpose()?,
            now_ms
        ],
    )?;
    let mode = if workspace.folders.is_empty() {
        CoreSessionMode::Chat
    } else {
        CoreSessionMode::Work
    };
    tx.execute(
        "WITH RECURSIVE subtree(id) AS (
           SELECT ?1 UNION ALL
           SELECT child.id FROM linden_session child JOIN subtree ON child.parent_id=subtree.id
         )
         UPDATE linden_session SET permissions_json=?2,updated_at_ms=?3,
           mode=CASE WHEN mode IS NULL THEN NULL ELSE ?4 END
         WHERE id IN (SELECT id FROM subtree)",
        params![root_id, serde_json::to_string(rules)?, now_ms, mode.as_db()],
    )?;
    Ok(())
}
