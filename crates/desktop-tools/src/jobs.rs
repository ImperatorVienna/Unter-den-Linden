//! Background shell commands, the `shell` kind of background task: the
//! per-engine registry, the output log and the observer the host uses to
//! record and announce them. Their IDs are task IDs (`task_…`).
//!
//! A background command runs under the same sandbox, environment and work
//! lease as a foreground one; only its time limit and output handling differ.
//! Its output goes to a log of rotating segments that keeps the most recent
//! output. Processes never outlive the engine.

use std::collections::HashMap;
use std::fs::{self, File, OpenOptions};
use std::io::{self, Read, Seek, SeekFrom, Write};
use std::path::{Path, PathBuf};
use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::{Arc, Mutex, OnceLock};
use std::time::Duration;

/// Total time limit of one background command.
pub const MAX_BACKGROUND_TIMEOUT: Duration = Duration::from_secs(2 * 60 * 60);
/// Size of one log segment; the log keeps the newest two.
pub const LOG_SEGMENT_BYTES: u64 = 4 * 1024 * 1024;
const LOG_SEGMENTS: usize = 2;
/// Largest piece of output one read returns.
pub const MAX_OUTPUT_READ_BYTES: usize = 64 * 1024;
pub const MAX_JOBS_PER_SESSION: usize = 4;
pub const MAX_JOBS_PER_ENGINE: usize = 8;

/// How a background command ended, as reported to the observer.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum JobEnd {
    Exited {
        exit: Option<i32>,
        signal: Option<i32>,
    },
    /// Stopped through `ShellJobs::stop`.
    Killed,
    Timeout,
    /// The work lease was revoked, or the command could not run.
    Interrupted,
}

pub struct JobStarted<'a> {
    pub task: &'a str,
    pub session_id: &'a str,
    pub command: &'a str,
    pub timeout_ms: u64,
}

/// The host records jobs durably and wakes the session when one ends.
pub trait JobObserver: Send + Sync {
    /// Called before the process starts; an error refuses the command.
    fn started(&self, job: &JobStarted<'_>) -> io::Result<()>;
    /// Called once, after the process group is gone.
    fn finished(&self, task: &str, session_id: &str, end: JobEnd);
}

struct Running {
    session_id: String,
    stop: Arc<AtomicBool>,
}

struct Inner {
    log_root: PathBuf,
    observer: OnceLock<Arc<dyn JobObserver>>,
    running: Mutex<HashMap<String, Running>>,
}

/// One per engine. Clones share the registry.
#[derive(Clone)]
pub struct ShellJobs {
    inner: Arc<Inner>,
}

/// A reserved job slot: the task ID, its log and the stop flag the runner polls.
pub(crate) struct Reservation {
    pub(crate) task: String,
    pub(crate) stop: Arc<AtomicBool>,
    pub(crate) log: JobLog,
}

#[derive(Debug, PartialEq, Eq)]
pub struct JobOutput {
    pub output: String,
    /// Offset to pass as `after` to continue reading.
    pub next: u64,
    /// True when output before the returned piece is no longer kept.
    pub skipped: bool,
}

impl ShellJobs {
    /// `log_root` is a private engine directory; one subdirectory per job.
    pub fn new(log_root: impl Into<PathBuf>) -> Self {
        Self {
            inner: Arc::new(Inner {
                log_root: log_root.into(),
                observer: OnceLock::new(),
                running: Mutex::new(HashMap::new()),
            }),
        }
    }

    /// Set once, when the host's state exists. Without an observer no
    /// background command starts.
    pub fn set_observer(&self, observer: Arc<dyn JobObserver>) -> bool {
        self.inner.observer.set(observer).is_ok()
    }

    /// Asks a running job of this session to stop. Returns false when the
    /// job is not running in this engine.
    pub fn stop(&self, session_id: &str, job: &str) -> bool {
        let running = self
            .inner
            .running
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner);
        match running.get(job) {
            Some(entry) if entry.session_id == session_id => {
                entry.stop.store(true, Ordering::SeqCst);
                true
            }
            _ => false,
        }
    }

    /// Stops every running job of the session (session deleted).
    pub fn stop_session(&self, session_id: &str) {
        let running = self
            .inner
            .running
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner);
        for entry in running.values() {
            if entry.session_id == session_id {
                entry.stop.store(true, Ordering::SeqCst);
            }
        }
    }

    pub fn is_running(&self, job: &str) -> bool {
        self.inner
            .running
            .lock()
            .is_ok_and(|running| running.contains_key(job))
    }

    pub fn running_count(&self, session_id: &str) -> usize {
        self.inner.running.lock().map_or(0, |running| {
            running
                .values()
                .filter(|entry| entry.session_id == session_id)
                .count()
        })
    }

    /// Reads a piece of a job's output. With `after`, continues from that
    /// offset; otherwise returns the last `tail` lines (default 50).
    pub fn output(
        &self,
        job: &str,
        after: Option<u64>,
        tail: Option<usize>,
    ) -> io::Result<JobOutput> {
        validate_task_id(job)?;
        read_log(&self.inner.log_root.join(job), after, tail)
    }

    /// Jobs that have a log directory, running or not.
    pub fn logged_jobs(&self) -> Vec<String> {
        let Ok(entries) = fs::read_dir(&self.inner.log_root) else {
            return Vec::new();
        };
        entries
            .filter_map(|entry| entry.ok()?.file_name().into_string().ok())
            .filter(|name| validate_task_id(name).is_ok())
            .collect()
    }

    /// Removes a finished job's log.
    pub fn remove_log(&self, job: &str) -> io::Result<()> {
        validate_task_id(job)?;
        if self.is_running(job) {
            return Err(io::Error::new(
                io::ErrorKind::ResourceBusy,
                "job is running",
            ));
        }
        match fs::remove_dir_all(self.inner.log_root.join(job)) {
            Err(error) if error.kind() == io::ErrorKind::NotFound => Ok(()),
            other => other,
        }
    }

    pub(crate) fn observer(&self) -> Option<Arc<dyn JobObserver>> {
        self.inner.observer.get().cloned()
    }

    pub(crate) fn reserve(&self, session_id: &str) -> io::Result<Reservation> {
        let mut running = self
            .inner
            .running
            .lock()
            .map_err(|_| io::Error::other("job registry unavailable"))?;
        if running.len() >= MAX_JOBS_PER_ENGINE
            || running
                .values()
                .filter(|entry| entry.session_id == session_id)
                .count()
                >= MAX_JOBS_PER_SESSION
        {
            return Err(io::Error::new(
                io::ErrorKind::QuotaExceeded,
                "too many background commands are running",
            ));
        }
        let task = format!("task_{:016x}{:016x}", fastrand::u64(..), fastrand::u64(..));
        let log = JobLog::create(&self.inner.log_root.join(&task))?;
        let stop = Arc::new(AtomicBool::new(false));
        running.insert(
            task.clone(),
            Running {
                session_id: session_id.to_owned(),
                stop: stop.clone(),
            },
        );
        Ok(Reservation { task, stop, log })
    }

    pub(crate) fn release(&self, job: &str) {
        if let Ok(mut running) = self.inner.running.lock() {
            running.remove(job);
        }
    }
}

/// The job slot of one session, handed to that session's shell runner.
#[derive(Clone)]
pub struct SessionJobs {
    pub(crate) jobs: ShellJobs,
    pub(crate) session_id: String,
}

impl SessionJobs {
    pub fn new(jobs: ShellJobs, session_id: impl Into<String>) -> Self {
        Self {
            jobs,
            session_id: session_id.into(),
        }
    }
}

pub fn validate_task_id(task: &str) -> io::Result<()> {
    let valid = task.len() > 5
        && task.len() <= 64
        && task.starts_with("task_")
        && task[5..].bytes().all(|byte| byte.is_ascii_alphanumeric());
    if valid {
        Ok(())
    } else {
        Err(io::Error::new(
            io::ErrorKind::InvalidInput,
            "invalid task ID",
        ))
    }
}

/// Output log of one job: segments named by their start offset.
pub(crate) struct JobLog {
    directory: PathBuf,
    segment: File,
    segment_start: u64,
    written: u64,
}

fn segment_name(start: u64) -> String {
    format!("{start:020}.log")
}

fn segments(directory: &Path) -> io::Result<Vec<(u64, PathBuf)>> {
    let mut found = Vec::new();
    for entry in fs::read_dir(directory)? {
        let entry = entry?;
        let name = entry.file_name();
        let Some(name) = name.to_str() else { continue };
        let Some(start) = name
            .strip_suffix(".log")
            .and_then(|value| value.parse().ok())
        else {
            continue;
        };
        found.push((start, entry.path()));
    }
    found.sort();
    Ok(found)
}

impl JobLog {
    fn create(directory: &Path) -> io::Result<Self> {
        fs::create_dir_all(directory.parent().unwrap_or(directory))?;
        fs::create_dir(directory)?;
        let segment = OpenOptions::new()
            .create_new(true)
            .write(true)
            .open(directory.join(segment_name(0)))?;
        Ok(Self {
            directory: directory.to_path_buf(),
            segment,
            segment_start: 0,
            written: 0,
        })
    }

    pub(crate) fn append(&mut self, mut bytes: &[u8]) -> io::Result<()> {
        while !bytes.is_empty() {
            if self.written >= LOG_SEGMENT_BYTES {
                self.rotate()?;
            }
            let room = usize::try_from(LOG_SEGMENT_BYTES - self.written).unwrap_or(usize::MAX);
            let (now, rest) = bytes.split_at(room.min(bytes.len()));
            self.segment.write_all(now)?;
            self.written += now.len() as u64;
            bytes = rest;
        }
        Ok(())
    }

    fn rotate(&mut self) -> io::Result<()> {
        let start = self.segment_start + self.written;
        self.segment = OpenOptions::new()
            .create_new(true)
            .write(true)
            .open(self.directory.join(segment_name(start)))?;
        self.segment_start = start;
        self.written = 0;
        let all = segments(&self.directory)?;
        for (_, path) in all.iter().take(all.len().saturating_sub(LOG_SEGMENTS)) {
            fs::remove_file(path)?;
        }
        Ok(())
    }
}

fn read_log(directory: &Path, after: Option<u64>, tail: Option<usize>) -> io::Result<JobOutput> {
    let all = segments(directory)?;
    let Some((base, _)) = all.first().cloned() else {
        return Ok(JobOutput {
            output: String::new(),
            next: 0,
            skipped: false,
        });
    };
    let mut lengths = Vec::with_capacity(all.len());
    for (_, path) in &all {
        lengths.push(fs::metadata(path)?.len());
    }
    let (last_start, _) = all[all.len() - 1];
    let end = last_start + lengths[lengths.len() - 1];
    let (from, tail_lines) = match after {
        Some(after) => (after.max(base).min(end), None),
        None => (
            end.saturating_sub(MAX_OUTPUT_READ_BYTES as u64).max(base),
            Some(tail.unwrap_or(50).max(1)),
        ),
    };
    let skipped = match after {
        Some(after) => after < base,
        None => base > 0 || from > base,
    };
    let until = (from + MAX_OUTPUT_READ_BYTES as u64).min(end);
    let mut bytes = Vec::with_capacity((until - from) as usize);
    for ((start, path), length) in all.iter().zip(&lengths) {
        let segment_end = start + length;
        if segment_end <= from || *start >= until {
            continue;
        }
        let offset = from.max(*start) - start;
        let take = until.min(segment_end) - start - offset;
        let mut file = File::open(path)?;
        file.seek(SeekFrom::Start(offset))?;
        let mut piece = Vec::with_capacity(take as usize);
        file.take(take).read_to_end(&mut piece)?;
        bytes.extend_from_slice(&piece);
    }
    let mut output = String::from_utf8_lossy(&bytes).into_owned();
    if let Some(lines) = tail_lines {
        let trimmed = output.strip_suffix('\n').unwrap_or(&output);
        if let Some(cut) = trimmed
            .rmatch_indices('\n')
            .nth(lines - 1)
            .map(|(index, _)| index + 1)
        {
            output = output[cut..].to_owned();
        }
    }
    Ok(JobOutput {
        output,
        next: until,
        skipped,
    })
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn log_keeps_the_newest_segments_and_reads_by_offset_or_tail() {
        let temp = tempfile::tempdir().unwrap();
        let directory = temp.path().join("task_abc");
        let mut log = JobLog::create(&directory).unwrap();
        let line = vec![b'x'; 1023];
        let mut total = 0u64;
        while total < LOG_SEGMENT_BYTES * 3 + 10 {
            log.append(&line).unwrap();
            log.append(b"\n").unwrap();
            total += 1024;
        }
        log.append(b"last line\n").unwrap();
        total += 10;
        assert_eq!(segments(&directory).unwrap().len(), LOG_SEGMENTS);

        let tail = read_log(&directory, None, Some(1)).unwrap();
        assert_eq!(tail.output, "last line\n");
        assert_eq!(tail.next, total);
        assert!(tail.skipped);

        let old = read_log(&directory, Some(0), None).unwrap();
        assert!(old.skipped, "the first segments were dropped");
        assert_eq!(old.output.len(), MAX_OUTPUT_READ_BYTES);
        let end = read_log(&directory, Some(total), None).unwrap();
        assert_eq!(end.output, "");
        assert!(!end.skipped);
    }

    #[test]
    fn registry_limits_running_jobs_per_session() {
        let temp = tempfile::tempdir().unwrap();
        let jobs = ShellJobs::new(temp.path());
        let reserved = (0..MAX_JOBS_PER_SESSION)
            .map(|_| jobs.reserve("ses_a").unwrap())
            .collect::<Vec<_>>();
        assert!(jobs.reserve("ses_a").is_err());
        assert!(jobs.stop("ses_a", &reserved[0].task));
        assert!(
            !jobs.stop("ses_b", &reserved[0].task),
            "another session's job"
        );
        assert!(reserved[0].stop.load(Ordering::SeqCst));
        jobs.release(&reserved[0].task);
        assert!(jobs.reserve("ses_a").is_ok());
        assert!(validate_task_id("task_../x").is_err());
    }
}
