//! Explicit, short-lived host grants for operations that precede a session.
//! The HTTP Basic credential and a caller-supplied `location` never create one.

#[cfg(unix)]
use super::prompt_api::AttachmentRoot;
use std::collections::BTreeMap;
use std::path::{Path, PathBuf};
use std::sync::{Arc, Condvar, Mutex};
use uuid::Uuid;

#[cfg(unix)]
use std::os::unix::fs::MetadataExt;

#[derive(Clone, Default)]
pub struct PreSessionWorkGrants {
    entries: Arc<Mutex<BTreeMap<PathBuf, GrantEntry>>>,
    /// With a host control channel, the private chat folder, once enabled:
    /// the user's approval of a call outside a conversation's folders opens
    /// that folder for the approved call only (`select_for_approved_call`).
    call_selection: Arc<Mutex<Option<PathBuf>>>,
}

/// A folder opened for one approved call. The permit is released before the
/// grant, whose drop waits for it.
struct CallGrant {
    _permit: WorkLeasePermit,
    _grant: PreSessionWorkGrant,
}

struct GrantEntry {
    id: Uuid,
    lease: Arc<LeaseState>,
    #[cfg(unix)]
    pinned: cap_std::fs::Dir,
    #[cfg(unix)]
    identity: (u64, u64),
}

// The map lock protects lookup and replacement only. Operations hold an
// execution permit, allowing unrelated roots to proceed during slow I/O.
#[derive(Default)]
struct LeaseState {
    status: Mutex<LeaseStatus>,
    idle: Condvar,
}

#[derive(Default)]
struct LeaseStatus {
    active: usize,
    revoked: bool,
}

impl LeaseState {
    fn revoke_and_wait(&self) {
        let mut status = self
            .status
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner);
        status.revoked = true;
        while status.active != 0 {
            status = self
                .idle
                .wait(status)
                .unwrap_or_else(std::sync::PoisonError::into_inner);
        }
    }
}

/// Hold until the last filesystem operation, including temporary-file cleanup.
/// A revoked or replaced lease can never yield a fresh permit.
#[must_use = "hold this permit until the file operation is finished"]
pub struct WorkLeasePermit {
    lease: Arc<LeaseState>,
}

impl Drop for WorkLeasePermit {
    fn drop(&mut self) {
        let mut status = self
            .lease
            .status
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner);
        status.active -= 1;
        if status.active == 0 {
            self.lease.idle.notify_all();
        }
    }
}

/// Keep this guard alive only while the trusted host is preparing a workspace.
/// Dropping it revokes the grant. There is deliberately no HTTP grant endpoint.
#[must_use = "dropping this guard revokes the pre-session workspace grant"]
pub struct PreSessionWorkGrant {
    owner: PreSessionWorkGrants,
    path: PathBuf,
    id: Uuid,
    lease: Arc<LeaseState>,
    #[cfg(unix)]
    identity: (u64, u64),
}

impl PreSessionWorkGrants {
    /// Grant one exact, already selected directory. The path must be canonical,
    /// and all its components must be real directories rather than symlinks.
    /// The trusted host must not call this on a path supplied solely by an
    /// untrusted request or model tool.
    pub fn grant(&self, path: &Path) -> Result<PreSessionWorkGrant, &'static str> {
        self.grant_with_id(path, Uuid::new_v4())
    }

    /// The private host channel supplies the UUID that all long-lived work
    /// must bind to. The ID cannot be reused for another active root.
    pub fn grant_with_id(
        &self,
        path: &Path,
        id: Uuid,
    ) -> Result<PreSessionWorkGrant, &'static str> {
        #[cfg(unix)]
        {
            if !path.is_absolute() || path.canonicalize().ok().as_deref() != Some(path) {
                return Err("Pre-session work root must be a canonical directory");
            }
            let pinned = AttachmentRoot::open(path)
                .map_err(|_| "Pre-session work root must not contain symlinks")?
                .into_directory();
            let identity =
                identity(&pinned).ok_or("Pre-session work root identity is unavailable")?;
            let lease = Arc::new(LeaseState::default());
            let mut entries = self
                .entries
                .lock()
                .map_err(|_| "Pre-session work grants are unavailable")?;
            if entries.values().any(|entry| entry.id == id) {
                return Err("Pre-session work lease ID is already active");
            }
            if let Some(old) = entries.get(path) {
                let mut status = old
                    .lease
                    .status
                    .lock()
                    .unwrap_or_else(std::sync::PoisonError::into_inner);
                // A replacement must not overlap I/O under the old ID.
                if status.active != 0 {
                    return Err("Pre-session work root is busy");
                }
                status.revoked = true;
            }
            entries.insert(
                path.to_path_buf(),
                GrantEntry {
                    id,
                    lease: lease.clone(),
                    pinned,
                    identity,
                },
            );
            Ok(PreSessionWorkGrant {
                owner: self.clone(),
                path: path.to_path_buf(),
                id,
                lease,
                identity,
            })
        }
        #[cfg(not(unix))]
        {
            let _ = (self, path, id);
            Err("Pre-session work grants need no-follow directory handles")
        }
    }

    /// For a host with a control channel: the host grants the folders
    /// conversations work in, and the user's approval of one call outside
    /// them (an `external_directory` answer, or a rule the user chose) opens
    /// that folder for that call. The private chat folder never opens.
    pub fn enable_call_selection(&self, chat_directory: &Path) {
        let chat_directory = chat_directory
            .canonicalize()
            .unwrap_or_else(|_| chat_directory.to_path_buf());
        if let Ok(mut held) = self.call_selection.lock() {
            *held = Some(chat_directory);
        }
    }

    /// Whether an approved call outside a conversation's folders may open its folder.
    pub fn approval_selects(&self) -> bool {
        self.call_selection.lock().is_ok_and(|held| held.is_some())
    }

    /// An execution permit for the canonical `folder` of an approved call
    /// outside the conversation's folders. The folder stays open only
    /// while the returned value lives, unless the host has granted it.
    pub fn select_for_approved_call(&self, folder: &Path) -> Option<Box<dyn Send>> {
        let chat_directory = self.call_selection.lock().ok()?.clone()?;
        if folder.starts_with(chat_directory) {
            return None;
        }
        if let Some(id) = self.current_grant(folder) {
            return self
                .acquire_exact(folder, id)
                .map(|permit| Box::new(permit) as Box<dyn Send>);
        }
        let grant = self.grant(folder).ok()?;
        let permit = self.acquire_exact(folder, grant.id())?;
        Some(Box::new(CallGrant {
            _permit: permit,
            _grant: grant,
        }))
    }

    /// Read the active identity of one exact host-issued grant. A copied path
    /// or an HTTP session location is not a grant. The ID changes on renewal,
    /// allowing long-lived tool runtimes to reject stale permission snapshots.
    pub fn current_grant(&self, path: &Path) -> Option<Uuid> {
        let entries = self.entries.lock().ok()?;
        let entry = entries.get(path)?;
        if entry
            .lease
            .status
            .lock()
            .ok()
            .is_none_or(|status| status.revoked)
        {
            return None;
        }
        #[cfg(unix)]
        if !entry_is_current(path, entry) {
            return None;
        }
        Some(entry.id)
    }

    /// Acquire an execution permit only for the exact lease ID observed
    /// before a possible approval pause. It holds no global map lock while
    /// the caller performs I/O.
    pub fn acquire_exact(&self, path: &Path, expected_id: Uuid) -> Option<WorkLeasePermit> {
        #[cfg(unix)]
        {
            let entries = self.entries.lock().ok()?;
            let entry = entries.get(path)?;
            if entry.id != expected_id || !entry_is_current(path, entry) {
                return None;
            }
            let mut status = entry.lease.status.lock().ok()?;
            if status.revoked {
                return None;
            }
            status.active = status.active.checked_add(1)?;
            Some(WorkLeasePermit {
                lease: entry.lease.clone(),
            })
        }
        #[cfg(not(unix))]
        {
            let _ = (self, path, expected_id);
            None
        }
    }
}

impl PreSessionWorkGrant {
    /// The canonical folder this grant covers.
    pub fn path(&self) -> &Path {
        &self.path
    }

    /// Stable identity of this exact grant, even if the same path is renewed.
    pub fn id(&self) -> Uuid {
        self.id
    }

    /// Device and inode pinned when the trusted host granted this root.
    #[cfg(unix)]
    pub fn directory_identity(&self) -> (u64, u64) {
        self.identity
    }

    /// Seal this exact generation before stopping a long-running child.
    /// New operations are denied immediately; Drop still waits for every
    /// already-acquired execution permit before the host may acknowledge.
    pub fn begin_revoke(&self) {
        let mut status = self
            .lease
            .status
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner);
        status.revoked = true;
    }
}

impl Drop for PreSessionWorkGrant {
    fn drop(&mut self) {
        // Leave a revoked tombstone until outstanding I/O drains. A newer
        // generation, if any, has a different LeaseState and is untouched.
        self.begin_revoke();
        self.lease.revoke_and_wait();
        if let Ok(mut entries) = self.owner.entries.lock() {
            if entries
                .get(&self.path)
                .is_some_and(|entry| entry.id == self.id)
            {
                entries.remove(&self.path);
            }
        }
    }
}

#[cfg(unix)]
fn entry_is_current(path: &Path, entry: &GrantEntry) -> bool {
    identity(&entry.pinned).is_some_and(|value| value == entry.identity)
        && AttachmentRoot::open(path)
            .ok()
            .map(AttachmentRoot::into_directory)
            .and_then(|current| identity(&current))
            .is_some_and(|value| value == entry.identity)
}

#[cfg(unix)]
fn identity(directory: &cap_std::fs::Dir) -> Option<(u64, u64)> {
    let metadata = directory
        .try_clone()
        .ok()?
        .into_std_file()
        .metadata()
        .ok()?;
    Some((metadata.dev(), metadata.ino()))
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
#[cfg(feature = "coding")]
pub(super) enum WorkspaceSource {
    PreSession(Uuid),
}

#[cfg(all(test, unix))]
mod tests {
    use super::*;
    use std::os::unix::fs::{symlink, MetadataExt};

    #[test]
    fn guard_identity_stays_bound_to_original_inode_after_path_replacement() {
        let temp = tempfile::tempdir().unwrap();
        let work = temp.path().join("work");
        let moved = temp.path().join("moved");
        let replacement = temp.path().join("replacement");
        std::fs::create_dir(&work).unwrap();
        std::fs::create_dir(&replacement).unwrap();
        let grants = PreSessionWorkGrants::default();
        let guard = grants.grant(&work).unwrap();
        let metadata = std::fs::metadata(&work).unwrap();
        let expected = (metadata.dev(), metadata.ino());
        assert_eq!(guard.directory_identity(), expected);

        std::fs::rename(&work, &moved).unwrap();
        std::fs::rename(&replacement, &work).unwrap();
        assert_eq!(guard.directory_identity(), expected);
        assert_ne!(guard.directory_identity(), {
            let replacement = std::fs::metadata(&work).unwrap();
            (replacement.dev(), replacement.ino())
        });
        assert!(grants.current_grant(&work).is_none());
    }

    #[test]
    fn grant_is_exact_short_lived_and_older_guard_cannot_revoke_a_newer_one() {
        let temp = tempfile::tempdir().unwrap();
        let work = temp.path().join("work");
        let other = temp.path().join("other");
        std::fs::create_dir(&work).unwrap();
        std::fs::create_dir(&other).unwrap();
        let grants = PreSessionWorkGrants::default();
        assert_eq!(grants.current_grant(&work), None);
        let first = grants.grant(&work).unwrap();
        let first_id = grants.current_grant(&work).unwrap();
        assert_eq!(grants.current_grant(&other), None);
        let second = grants.grant(&work).unwrap();
        let second_id = grants.current_grant(&work).unwrap();
        assert_ne!(first_id, second_id);
        drop(first);
        assert_eq!(grants.current_grant(&work), Some(second_id));
        drop(second);
        assert_eq!(grants.current_grant(&work), None);
    }

    #[test]
    fn exact_permit_blocks_revocation_until_file_io_finishes() {
        use std::sync::mpsc;
        use std::thread;
        use std::time::Duration;

        let temp = tempfile::tempdir().unwrap();
        let work = temp.path().join("work");
        std::fs::create_dir(&work).unwrap();
        let grants = PreSessionWorkGrants::default();
        let guard = grants.grant(&work).unwrap();
        let old_id = grants.current_grant(&work).unwrap();
        let permit = grants.acquire_exact(&work, old_id).unwrap();
        let (started_tx, started_rx) = mpsc::channel();
        let (finished_tx, finished_rx) = mpsc::channel();
        let revoker = thread::spawn(move || {
            started_tx.send(()).unwrap();
            drop(guard);
            finished_tx.send(()).unwrap();
        });
        started_rx.recv().unwrap();
        assert!(
            finished_rx.recv_timeout(Duration::from_millis(50)).is_err(),
            "revocation must wait while the old permit can still perform I/O"
        );
        assert!(
            grants.grant(&work).is_err(),
            "a new lease cannot overlap an active old permit"
        );
        drop(permit);
        finished_rx.recv_timeout(Duration::from_secs(2)).unwrap();
        revoker.join().unwrap();
        assert!(grants.acquire_exact(&work, old_id).is_none());
        let renewed = grants.grant(&work).unwrap();
        let new_id = grants.current_grant(&work).unwrap();
        assert_ne!(old_id, new_id);
        assert!(grants.acquire_exact(&work, old_id).is_none());
        assert!(grants.acquire_exact(&work, new_id).is_some());
        drop(renewed);
    }

    #[test]
    fn begin_revoke_blocks_new_permits_before_waiting_for_old_io() {
        let temp = tempfile::tempdir().unwrap();
        let work = temp.path().join("work");
        std::fs::create_dir(&work).unwrap();
        let grants = PreSessionWorkGrants::default();
        let guard = grants.grant(&work).unwrap();
        let id = guard.id();
        let permit = grants.acquire_exact(&work, id).unwrap();
        guard.begin_revoke();
        assert_eq!(grants.current_grant(&work), None);
        assert!(grants.acquire_exact(&work, id).is_none());
        assert!(
            grants.grant(&work).is_err(),
            "old I/O must drain before regrant"
        );
        drop(permit);
        drop(guard);
        let renewed = grants.grant(&work).unwrap();
        assert_ne!(renewed.id(), id);
    }

    #[test]
    fn active_permit_does_not_hold_global_grant_map_lock() {
        use std::sync::mpsc;
        use std::thread;
        use std::time::Duration;

        let temp = tempfile::tempdir().unwrap();
        let first = temp.path().join("first");
        let second = temp.path().join("second");
        std::fs::create_dir(&first).unwrap();
        std::fs::create_dir(&second).unwrap();
        let grants = PreSessionWorkGrants::default();
        let first_guard = grants.grant(&first).unwrap();
        let first_id = grants.current_grant(&first).unwrap();
        let permit = grants.acquire_exact(&first, first_id).unwrap();
        let other_grants = grants.clone();
        let (done_tx, done_rx) = mpsc::channel();
        let other = thread::spawn(move || {
            let second_guard = other_grants.grant(&second).unwrap();
            let second_id = other_grants.current_grant(&second).unwrap();
            let second_permit = other_grants.acquire_exact(&second, second_id).unwrap();
            done_tx.send(()).unwrap();
            drop(second_permit);
            drop(second_guard);
        });
        done_rx
            .recv_timeout(Duration::from_secs(2))
            .expect("unrelated root must not wait for first permit");
        other.join().unwrap();
        drop(permit);
        drop(first_guard);
    }

    #[test]
    fn replacement_is_rejected_while_old_permit_is_active() {
        let temp = tempfile::tempdir().unwrap();
        let work = temp.path().join("work");
        std::fs::create_dir(&work).unwrap();
        let grants = PreSessionWorkGrants::default();
        let old_guard = grants.grant(&work).unwrap();
        let old_id = grants.current_grant(&work).unwrap();
        let permit = grants.acquire_exact(&work, old_id).unwrap();
        assert!(grants.grant(&work).is_err());
        assert_eq!(grants.current_grant(&work), Some(old_id));
        drop(permit);
        let new_guard = grants.grant(&work).unwrap();
        let new_id = grants.current_grant(&work).unwrap();
        assert_ne!(old_id, new_id);
        drop(old_guard);
        assert_eq!(grants.current_grant(&work), Some(new_id));
        drop(new_guard);
    }

    #[test]
    fn replacement_or_symlink_at_granted_root_invalidates_the_grant() {
        let temp = tempfile::tempdir().unwrap();
        let work = temp.path().join("work");
        let moved = temp.path().join("moved");
        let other = temp.path().join("other");
        std::fs::create_dir(&work).unwrap();
        std::fs::create_dir(&other).unwrap();
        let grants = PreSessionWorkGrants::default();
        let guard = grants.grant(&work).unwrap();
        assert!(grants.current_grant(&work).is_some());
        std::fs::rename(&work, &moved).unwrap();
        symlink(&other, &work).unwrap();
        assert_eq!(grants.current_grant(&work), None);
        assert!(grants.grant(&work).is_err());
        std::fs::remove_file(&work).unwrap();
        std::fs::create_dir(&work).unwrap();
        assert_eq!(grants.current_grant(&work), None);
        drop(guard);
    }
}
