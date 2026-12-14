//! A process-wide proof that this host opened the exact database after
//! acquiring its persistent sidecar lock. The type cannot be fabricated from
//! an ordinary `SessionStore` or a reopened SQLite connection.

use crate::{Result as StoreResult, SessionStore};
use std::fs::{self, File, OpenOptions};
use std::io;
use std::path::{Path, PathBuf};

pub struct ExclusiveDatabaseOwner {
    lock: ExclusiveDatabaseLock,
    store: SessionStore,
}

pub struct ExclusiveDatabaseLock {
    file: File,
    lock_path: PathBuf,
    database_path: PathBuf,
    #[cfg(unix)]
    lock_identity: (u64, u64),
    #[cfg(unix)]
    database_identity: (u64, u64),
}

impl ExclusiveDatabaseLock {
    pub(crate) fn identity(&self) -> Option<(String, String, String, String)> {
        #[cfg(unix)]
        {
            Some((
                self.lock_identity.0.to_string(),
                self.lock_identity.1.to_string(),
                self.database_identity.0.to_string(),
                self.database_identity.1.to_string(),
            ))
        }
        #[cfg(not(unix))]
        {
            None
        }
    }

    /// A removed/replaced sidecar or database path invalidates recovery
    /// authority, even while this process still holds the old file handle.
    pub fn is_current(&self) -> bool {
        #[cfg(unix)]
        {
            use std::os::unix::fs::MetadataExt;
            let Ok(lock_at_path) = fs::symlink_metadata(&self.lock_path) else {
                return false;
            };
            let Ok(database_at_path) = fs::symlink_metadata(&self.database_path) else {
                return false;
            };
            let Ok(held_lock) = self.file.metadata() else {
                return false;
            };
            !lock_at_path.file_type().is_symlink()
                && !database_at_path.file_type().is_symlink()
                && (lock_at_path.dev(), lock_at_path.ino()) == self.lock_identity
                && (held_lock.dev(), held_lock.ino()) == self.lock_identity
                && (database_at_path.dev(), database_at_path.ino()) == self.database_identity
        }
        #[cfg(not(unix))]
        {
            false
        }
    }
}

impl ExclusiveDatabaseOwner {
    pub fn open(database: &Path) -> io::Result<Self> {
        let parent = database
            .parent()
            .ok_or_else(|| io::Error::other("database path has no parent"))?;
        fs::create_dir_all(parent)?;
        let canonical_parent = parent.canonicalize()?;
        let file_name = database
            .file_name()
            .ok_or_else(|| io::Error::other("database path has no file name"))?;
        let canonical_database = match fs::symlink_metadata(database) {
            Ok(_) => database.canonicalize()?,
            Err(error) if error.kind() == io::ErrorKind::NotFound => {
                canonical_parent.join(file_name)
            }
            Err(error) => return Err(error),
        };
        let lock_path = sidecar_path(&canonical_database)?;
        let mut options = OpenOptions::new();
        options.read(true).write(true).create(true);
        #[cfg(unix)]
        {
            use std::os::unix::fs::OpenOptionsExt;
            options.mode(0o600).custom_flags(libc::O_NOFOLLOW);
        }
        let lock = options.open(&lock_path)?;
        if !lock.metadata()?.is_file() {
            return Err(io::Error::other("database lock is not a regular file"));
        }
        lock.try_lock().map_err(|error| match error {
            fs::TryLockError::WouldBlock => io::Error::new(
                io::ErrorKind::WouldBlock,
                "database is already in use by another linden-core instance",
            ),
            fs::TryLockError::Error(error) => error,
        })?;
        // Keep the sidecar file and its live File handle. Unlinking the file
        // could let another process lock a different inode at this path.
        let store = SessionStore::open(&canonical_database).map_err(io::Error::other)?;
        #[cfg(unix)]
        let (lock_identity, database_identity) = {
            use std::os::unix::fs::MetadataExt;
            let lock_metadata = lock.metadata()?;
            let database_metadata = fs::symlink_metadata(&canonical_database)?;
            if database_metadata.file_type().is_symlink() {
                return Err(io::Error::other("database path changed while opening"));
            }
            (
                (lock_metadata.dev(), lock_metadata.ino()),
                (database_metadata.dev(), database_metadata.ino()),
            )
        };
        let lock = ExclusiveDatabaseLock {
            file: lock,
            lock_path,
            database_path: canonical_database,
            #[cfg(unix)]
            lock_identity,
            #[cfg(unix)]
            database_identity,
        };
        Ok(Self { lock, store })
    }

    pub fn store_mut(&mut self) -> &mut SessionStore {
        &mut self.store
    }

    pub fn register_new_run_owner(&mut self) -> StoreResult<String> {
        #[cfg(unix)]
        if !self.lock.is_current() {
            return Err(crate::StoreError::Unavailable(
                "Exclusive database lock was replaced",
            ));
        }
        self.store
            .register_exclusive_run_owner_after_lock(self.lock.identity())
    }

    pub fn into_parts(self) -> (ExclusiveDatabaseLock, SessionStore) {
        (self.lock, self.store)
    }
}

fn sidecar_path(database: &Path) -> io::Result<PathBuf> {
    let mut lock_name = database
        .file_name()
        .ok_or_else(|| io::Error::other("database path has no file name"))?
        .to_os_string();
    lock_name.push(".lock");
    Ok(database.with_file_name(lock_name))
}
