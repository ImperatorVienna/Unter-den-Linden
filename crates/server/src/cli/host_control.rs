//! Private host-control channel over the engine's standard input and output.
//! Holding the other end of those pipes is the authority; HTTP Basic and a
//! client-supplied location are not.
//!
//! The trusted host starts the engine with `--host-control stdio` and piped
//! stdin/stdout; it is the only process holding the other ends, and the engine
//! gives no child process either pipe. The engine's first frame announces its
//! HTTP address. The channel owns every workspace lease it creates; end of
//! input revokes all of them, and the engine then exits.

use super::private_mcp_control::{parse_decisions, Init as PrivateMcpInit, PrivateMcpControl};
#[cfg(feature = "coding")]
use linden_desktop_tools::shell::ShellLeaseRegistry;
#[cfg(feature = "coding")]
use linden_server::TerminalRevoke;
use linden_server::{PreSessionWorkGrant, PreSessionWorkGrants};
use linden_skills::{import_skills, remove_skill, ImportStatus, RemoveStatus};
use serde::Deserialize;
use serde_json::{json, Value};
use std::collections::BTreeMap;
use std::io::{self, Read, Write};
use std::path::{Path, PathBuf};
use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::mpsc::{self, Receiver, RecvTimeoutError};
use std::sync::Arc;
use std::time::Duration;
use tokio_util::sync::CancellationToken;
use uuid::Uuid;

const MAX_FRAME: usize = 2 * 1024 * 1024;
const MAX_SMALL_FRAME: usize = 4096;
const MAX_RESPONSE_FRAME: usize = 64 * 1024;
const MAX_LEASES: usize = 128;
// Frames read ahead of the one being handled. The host waits for each answer,
// so more than this means a misbehaving host.
const MAX_QUEUED_FRAMES: usize = 8;

#[derive(Deserialize)]
#[serde(tag = "op", rename_all = "snake_case", deny_unknown_fields)]
enum Request {
    GrantWorkRoot {
        v: u8,
        id: String,
        lease_id: String,
        path: String,
    },
    RevokeWorkRoot {
        v: u8,
        id: String,
        lease_id: String,
    },
    ImportSkill {
        v: u8,
        id: String,
        path: String,
    },
    RemoveSkill {
        v: u8,
        id: String,
        name: String,
    },
    PreviewMcpImport {
        v: u8,
        id: String,
        format: String,
        content: String,
    },
    CommitMcpImport {
        v: u8,
        id: String,
        draft_id: String,
        expected_revision: u64,
        decisions: Vec<Value>,
    },
    SetMcpEnabled {
        v: u8,
        id: String,
        service_id: String,
        enabled: bool,
        expected_revision: u64,
    },
    RemoveMcpService {
        v: u8,
        id: String,
        service_id: String,
        expected_revision: u64,
    },
    BeginMcpOauth {
        v: u8,
        id: String,
        service_id: String,
        expected_revision: u64,
    },
    McpOauthStatus {
        v: u8,
        id: String,
        attempt_id: String,
    },
    CancelMcpOauth {
        v: u8,
        id: String,
        attempt_id: String,
    },
}

struct Lease {
    path: PathBuf,
    grant_id: Uuid,
    _guard: PreSessionWorkGrant,
}

/// What runs inside a host work folder and must stop when the host releases
/// it: the model shell and user terminals. Both are coding features; a build
/// without them grants no work folders, so there is nothing to stop.
#[derive(Default)]
pub struct WorkRootRevocation {
    #[cfg(feature = "coding")]
    pub pty: Option<TerminalRevoke>,
    #[cfg(feature = "coding")]
    pub shell: ShellLeaseRegistry,
}

impl WorkRootRevocation {
    /// Cancel model shell commands in the folder and wait for their processes.
    fn stop_shell(&self, grant_id: Uuid) {
        #[cfg(feature = "coding")]
        self.shell.revoke_and_wait(&grant_id.to_string());
        #[cfg(not(feature = "coding"))]
        let _ = grant_id;
    }

    /// Stop user terminals in the folder and wait for their processes to exit.
    fn stop_terminals(&self, grant_id: Uuid) -> io::Result<()> {
        #[cfg(feature = "coding")]
        if let Some(pty) = &self.pty {
            pty.stop_and_wait(grant_id)?;
        }
        #[cfg(not(feature = "coding"))]
        let _ = grant_id;
        Ok(())
    }
}

/// One host connection: frames read by a background thread, answers written
/// in order. The reader keeps reading ahead, so end of input is noticed even
/// while frames are still queued.
pub struct Channel {
    frames: Receiver<io::Result<Option<Vec<u8>>>>,
    closed: Arc<AtomicBool>,
    output: Box<dyn Write + Send>,
}

impl Channel {
    /// The engine's own standard input and output.
    pub fn stdio() -> Self {
        Self::new(io::stdin(), io::stdout())
    }

    pub fn new(input: impl Read + Send + 'static, output: impl Write + Send + 'static) -> Self {
        let (sender, frames) = mpsc::sync_channel(MAX_QUEUED_FRAMES);
        let closed = Arc::new(AtomicBool::new(false));
        let reader_closed = closed.clone();
        std::thread::spawn(move || {
            let mut input = input;
            loop {
                let item = read_input_frame(&mut input);
                let last = !matches!(item, Ok(Some(_)));
                if last {
                    reader_closed.store(true, Ordering::Release);
                }
                if sender.send(item).is_err() || last {
                    return;
                }
            }
        });
        Self {
            frames,
            closed,
            output: Box::new(output),
        }
    }

    /// The first frame: where the engine's HTTP server listens.
    pub fn announce_ready(&mut self, url: &str) -> io::Result<()> {
        write_frame(self, &json!({"v":1,"op":"ready","url":url}))
    }

    /// False once the host closed its end (or sent a broken frame), even if
    /// frames it sent before that are still waiting to be handled.
    fn peer_live(&self) -> bool {
        !self.closed.load(Ordering::Acquire)
    }
}

fn read_input_frame(input: &mut impl Read) -> io::Result<Option<Vec<u8>>> {
    let mut header = [0u8; 4];
    if !read_exact_or_eof(input, &mut header)? {
        return Ok(None);
    }
    let length = u32::from_be_bytes(header) as usize;
    if length == 0 || length > MAX_FRAME {
        return Err(io::Error::new(
            io::ErrorKind::InvalidData,
            "invalid control frame",
        ));
    }
    let mut frame = vec![0; length];
    if !read_exact_or_eof(input, &mut frame)? {
        return Err(io::Error::new(
            io::ErrorKind::UnexpectedEof,
            "incomplete control frame",
        ));
    }
    Ok(Some(frame))
}

/// False at end of input before the first byte; a partial read is an error.
fn read_exact_or_eof(input: &mut impl Read, buffer: &mut [u8]) -> io::Result<bool> {
    let mut consumed = 0;
    while consumed < buffer.len() {
        match input.read(&mut buffer[consumed..]) {
            Ok(0) if consumed == 0 => return Ok(false),
            Ok(0) => {
                return Err(io::Error::new(
                    io::ErrorKind::UnexpectedEof,
                    "incomplete control frame",
                ))
            }
            Ok(bytes) => consumed += bytes,
            Err(error) if error.kind() == io::ErrorKind::Interrupted => {}
            Err(error) => return Err(error),
        }
    }
    Ok(true)
}

#[cfg(test)]
pub fn serve(
    stream: Channel,
    grants: PreSessionWorkGrants,
    cancellation: CancellationToken,
) -> io::Result<()> {
    serve_with_private(
        stream,
        grants,
        cancellation,
        None,
        None,
        WorkRootRevocation::default(),
    )
}

pub fn serve_with_private(
    mut stream: Channel,
    grants: PreSessionWorkGrants,
    cancellation: CancellationToken,
    private_init: Option<PrivateMcpInit>,
    skill_root: Option<PathBuf>,
    revocation: WorkRootRevocation,
) -> io::Result<()> {
    let mut leases = BTreeMap::<Uuid, Lease>::new();
    let mut private = private_init.and_then(|init| {
        let grant_slot = init.grants.clone();
        let listing = init.listing.clone();
        match PrivateMcpControl::initialize(init) {
            Ok(control) => Some(control),
            Err(_) => {
                grant_slot
                    .read()
                    .unwrap_or_else(std::sync::PoisonError::into_inner)
                    .replace([]);
                listing.fail();
                None
            }
        }
    });
    let mut result = (|| -> io::Result<()> {
        loop {
            if cancellation.is_cancelled() {
                return Ok(());
            }
            let Some(frame) = read_frame(&mut stream, &cancellation)? else {
                return Ok(());
            };
            let mut fatal = None;
            let response = dispatch(
                &frame,
                &grants,
                &mut leases,
                &revocation,
                &mut fatal,
                DispatchFeatures {
                    private: private.as_mut(),
                    skill_root: skill_root.as_deref(),
                },
                &stream,
            );
            if let Some(error) = fatal {
                return Err(error);
            }
            write_frame(&mut stream, &response)?;
        }
    })();
    // EOF, cancellation, and malformed frames revoke model shell and PTY
    // capabilities before releasing each host work-root grant. There is no
    // response to wait for here.
    for lease in leases.into_values() {
        let grant_id = lease.grant_id;
        lease._guard.begin_revoke();
        revocation.stop_shell(grant_id);
        drop(lease);
        if let Err(error) = revocation.stop_terminals(grant_id) {
            if result.is_ok() {
                result = Err(error);
            }
        }
    }
    result
}

fn read_frame(
    stream: &mut Channel,
    cancellation: &CancellationToken,
) -> io::Result<Option<Vec<u8>>> {
    loop {
        if cancellation.is_cancelled() {
            return Ok(None);
        }
        match stream.frames.recv_timeout(Duration::from_millis(250)) {
            Ok(item) => return item,
            Err(RecvTimeoutError::Timeout) => {}
            Err(RecvTimeoutError::Disconnected) => return Ok(None),
        }
    }
}

fn write_frame(stream: &mut Channel, value: &Value) -> io::Result<()> {
    let bytes = serde_json::to_vec(value).map_err(io::Error::other)?;
    if bytes.len() > MAX_RESPONSE_FRAME {
        return Err(io::Error::other("control response too large"));
    }
    let length =
        u32::try_from(bytes.len()).map_err(|_| io::Error::other("control response too large"))?;
    stream.output.write_all(&length.to_be_bytes())?;
    stream.output.write_all(&bytes)?;
    stream.output.flush()
}

fn valid_id(id: &str) -> bool {
    !id.is_empty()
        && id.len() <= 64
        && id
            .bytes()
            .all(|byte| byte.is_ascii_alphanumeric() || byte == b'-' || byte == b'_')
}

fn valid_service_id(service_id: &str) -> bool {
    valid_id(service_id)
}

struct DispatchFeatures<'a> {
    private: Option<&'a mut PrivateMcpControl>,
    skill_root: Option<&'a Path>,
}

fn dispatch(
    frame: &[u8],
    grants: &PreSessionWorkGrants,
    leases: &mut BTreeMap<Uuid, Lease>,
    revoke: &WorkRootRevocation,
    fatal: &mut Option<io::Error>,
    features: DispatchFeatures<'_>,
    stream: &Channel,
) -> Value {
    let DispatchFeatures {
        private,
        skill_root,
    } = features;
    let request: Request = match serde_json::from_slice(frame) {
        Ok(request) => request,
        Err(_) => return json!({"v":1,"ok":false,"code":"invalid_request"}),
    };
    match request {
        Request::GrantWorkRoot {
            v,
            id,
            lease_id,
            path,
        } => {
            if v != 1 || !valid_id(&id) || frame.len() > MAX_SMALL_FRAME {
                return json!({"v":1,"ok":false,"code":"invalid_request"});
            }
            // Work folders are a coding feature; a build without it grants none.
            if !linden_server::CODING {
                let _ = (lease_id, path);
                return json!({"v":1,"id":id,"ok":false,"code":"coding_unavailable"});
            }
            let Ok(lease_id) = Uuid::parse_str(&lease_id) else {
                return json!({"v":1,"id":id,"ok":false,"code":"invalid_lease"});
            };
            if leases.contains_key(&lease_id) || leases.len() >= MAX_LEASES {
                return json!({"v":1,"id":id,"ok":false,"code":"lease_conflict"});
            }
            let path = PathBuf::from(path);
            if leases.values().any(|lease| lease.path == path) {
                return json!({"v":1,"id":id,"ok":false,"code":"lease_conflict"});
            }
            let Ok(guard) = grants.grant_with_id(&path, lease_id) else {
                return json!({"v":1,"id":id,"ok":false,"code":"invalid_path"});
            };
            // A missing sandbox keeps file/PTY grants usable, but model
            // shell is unavailable. Never fall back to an unsandboxed runner.
            #[cfg(all(feature = "coding", target_os = "linux", target_arch = "x86_64"))]
            let _shell_available = revoke
                .shell
                .grant(&guard.id().to_string(), &path, guard.directory_identity())
                .is_ok();
            leases.insert(
                lease_id,
                Lease {
                    path,
                    grant_id: guard.id(),
                    _guard: guard,
                },
            );
            json!({"v":1,"id":id,"ok":true})
        }
        Request::RevokeWorkRoot { v, id, lease_id } => {
            if v != 1 || !valid_id(&id) || frame.len() > MAX_SMALL_FRAME {
                return json!({"v":1,"ok":false,"code":"invalid_request"});
            }
            let Ok(lease_id) = Uuid::parse_str(&lease_id) else {
                return json!({"v":1,"id":id,"ok":false,"code":"invalid_lease"});
            };
            let Some(lease) = leases.remove(&lease_id) else {
                return json!({"v":1,"id":id,"ok":false,"code":"unknown_lease"});
            };
            let grant_id = lease.grant_id;
            lease._guard.begin_revoke();
            revoke.stop_shell(grant_id);
            drop(lease);
            if let Err(error) = revoke.stop_terminals(grant_id) {
                // Never send a successful revoke response without a
                // confirmed child exit. Closing the channel also revokes
                // every remaining lease on this connection.
                *fatal = Some(error);
                return json!({"v":1,"id":id,"ok":false,"code":"invalid_request"});
            }
            json!({"v":1,"id":id,"ok":true})
        }
        Request::ImportSkill { v, id, path } => {
            if v != 1 || !valid_id(&id) || frame.len() > MAX_SMALL_FRAME {
                return json!({"v":1,"ok":false,"code":"invalid_request"});
            }
            let Some(root) = skill_root else {
                return json!({"v":1,"id":id,"ok":false,"code":"skill-unavailable"});
            };
            let result = import_skills(root, &[PathBuf::from(path)]).remove(0);
            match result.status {
                ImportStatus::Imported => {
                    json!({"v":1,"id":id,"ok":true,"data":{"status":"added","directory":result.target}})
                }
                ImportStatus::Existing => {
                    json!({"v":1,"id":id,"ok":true,"data":{"status":"exists","directory":result.target}})
                }
                ImportStatus::Collision => {
                    json!({"v":1,"id":id,"ok":false,"code":"skill-conflict"})
                }
                ImportStatus::Path => json!({"v":1,"id":id,"ok":false,"code":"skill-path"}),
                ImportStatus::TooLarge => {
                    json!({"v":1,"id":id,"ok":false,"code":"skill-too-large"})
                }
                ImportStatus::Invalid => json!({"v":1,"id":id,"ok":false,"code":"skill-invalid"}),
                ImportStatus::Unreadable => {
                    json!({"v":1,"id":id,"ok":false,"code":"skill-unavailable"})
                }
            }
        }
        Request::RemoveSkill { v, id, name } => {
            if v != 1 || !valid_id(&id) || frame.len() > MAX_SMALL_FRAME {
                return json!({"v":1,"ok":false,"code":"invalid_request"});
            }
            let Some(root) = skill_root else {
                return json!({"v":1,"id":id,"ok":false,"code":"skill-unavailable"});
            };
            match remove_skill(root, &name) {
                RemoveStatus::Removed => {
                    json!({"v":1,"id":id,"ok":true,"data":{"status":"removed"}})
                }
                RemoveStatus::Missing => {
                    json!({"v":1,"id":id,"ok":false,"code":"skill-not-imported"})
                }
                RemoveStatus::Invalid => json!({"v":1,"id":id,"ok":false,"code":"skill-path"}),
                RemoveStatus::Unreadable => {
                    json!({"v":1,"id":id,"ok":false,"code":"skill-unavailable"})
                }
            }
        }
        Request::PreviewMcpImport {
            v,
            id,
            format,
            content,
        } => {
            if v != 1 || !valid_id(&id) {
                return json!({"v":1,"ok":false,"code":"invalid_request"});
            }
            let Some(private) = private else {
                return json!({"v":1,"id":id,"ok":false,"code":"private_mcp_unavailable"});
            };
            match private.preview(&format, &content) {
                Ok(data) => json!({"v":1,"id":id,"ok":true,"data":data}),
                Err(code) => json!({"v":1,"id":id,"ok":false,"code":code}),
            }
        }
        Request::CommitMcpImport {
            v,
            id,
            draft_id,
            expected_revision,
            decisions,
        } => {
            if v != 1 || !valid_id(&id) || frame.len() > MAX_SMALL_FRAME {
                return json!({"v":1,"ok":false,"code":"invalid_request"});
            }
            let Some(private) = private else {
                return json!({"v":1,"id":id,"ok":false,"code":"private_mcp_unavailable"});
            };
            let decisions = match parse_decisions(&decisions) {
                Ok(decisions) => decisions,
                Err(code) => return json!({"v":1,"id":id,"ok":false,"code":code}),
            };
            match private.commit(&draft_id, expected_revision, decisions) {
                Ok(data) => json!({"v":1,"id":id,"ok":true,"data":data}),
                Err(code) => json!({"v":1,"id":id,"ok":false,"code":code}),
            }
        }
        Request::SetMcpEnabled {
            v,
            id,
            service_id,
            enabled,
            expected_revision,
        } => {
            if v != 1 || !valid_id(&id) || frame.len() > MAX_SMALL_FRAME {
                return json!({"v":1,"ok":false,"code":"invalid_request"});
            }
            if !valid_service_id(&service_id) {
                return json!({"v":1,"id":id,"ok":false,"code":"invalid_request"});
            }
            let Some(private) = private else {
                return json!({"v":1,"id":id,"ok":false,"code":"private_mcp_unavailable"});
            };
            match private.set_enabled(&service_id, enabled, expected_revision) {
                Ok(data) => json!({"v":1,"id":id,"ok":true,"data":data}),
                Err(code) => json!({"v":1,"id":id,"ok":false,"code":code}),
            }
        }
        Request::RemoveMcpService {
            v,
            id,
            service_id,
            expected_revision,
        } => {
            if v != 1 || !valid_id(&id) || frame.len() > MAX_SMALL_FRAME {
                return json!({"v":1,"ok":false,"code":"invalid_request"});
            }
            if !valid_service_id(&service_id) {
                return json!({"v":1,"id":id,"ok":false,"code":"invalid_request"});
            }
            let Some(private) = private else {
                return json!({"v":1,"id":id,"ok":false,"code":"private_mcp_unavailable"});
            };
            match private.remove(&service_id, expected_revision) {
                Ok(data) => json!({"v":1,"id":id,"ok":true,"data":data}),
                Err(code) => json!({"v":1,"id":id,"ok":false,"code":code}),
            }
        }
        Request::BeginMcpOauth {
            v,
            id,
            service_id,
            expected_revision,
        } => {
            if v != 1
                || !valid_id(&id)
                || !valid_service_id(&service_id)
                || frame.len() > MAX_SMALL_FRAME
            {
                return json!({"v":1,"ok":false,"code":"invalid_request"});
            }
            let Some(private) = private else {
                return json!({"v":1,"id":id,"ok":false,"code":"private_mcp_unavailable"});
            };
            match private.begin_oauth(&service_id, expected_revision, || stream.peer_live()) {
                Ok(data) => json!({"v":1,"id":id,"ok":true,"data":data}),
                Err(code) => json!({"v":1,"id":id,"ok":false,"code":code}),
            }
        }
        Request::McpOauthStatus { v, id, attempt_id } => {
            if v != 1 || !valid_id(&id) || frame.len() > MAX_SMALL_FRAME {
                return json!({"v":1,"ok":false,"code":"invalid_request"});
            }
            let Some(private) = private else {
                return json!({"v":1,"id":id,"ok":false,"code":"private_mcp_unavailable"});
            };
            match private.oauth_status(&attempt_id, || stream.peer_live()) {
                Ok(data) => json!({"v":1,"id":id,"ok":true,"data":data}),
                Err(code) => json!({"v":1,"id":id,"ok":false,"code":code}),
            }
        }
        Request::CancelMcpOauth { v, id, attempt_id } => {
            if v != 1 || !valid_id(&id) || frame.len() > MAX_SMALL_FRAME {
                return json!({"v":1,"ok":false,"code":"invalid_request"});
            }
            let Some(private) = private else {
                return json!({"v":1,"id":id,"ok":false,"code":"private_mcp_unavailable"});
            };
            match private.cancel_oauth(&attempt_id) {
                Ok(data) => json!({"v":1,"id":id,"ok":true,"data":data}),
                Err(code) => json!({"v":1,"id":id,"ok":false,"code":code}),
            }
        }
    }
}

#[cfg(all(test, unix))]
mod tests {
    use super::*;
    use std::os::unix::net::UnixStream;
    use std::thread;

    // The engine end of a connected pair stands in for its stdin/stdout.
    fn channel(core: UnixStream) -> Channel {
        Channel::new(core.try_clone().unwrap(), core)
    }

    fn exchange(stream: &mut UnixStream, request: &Value) -> Value {
        let bytes = serde_json::to_vec(request).unwrap();
        stream
            .write_all(&(bytes.len() as u32).to_be_bytes())
            .unwrap();
        stream.write_all(&bytes).unwrap();
        let mut header = [0u8; 4];
        stream.read_exact(&mut header).unwrap();
        let mut frame = vec![0; u32::from_be_bytes(header) as usize];
        stream.read_exact(&mut frame).unwrap();
        serde_json::from_slice(&frame).unwrap()
    }

    #[test]
    fn trusted_host_imports_and_removes_account_skill() {
        let fixture = tempfile::tempdir().unwrap();
        let source = fixture.path().join("library/example");
        let account = fixture.path().join("config/linden/skills");
        std::fs::create_dir_all(&source).unwrap();
        std::fs::create_dir_all(&account).unwrap();
        std::fs::write(
            source.join("SKILL.md"),
            "---\nname: Example\n---\nUse this skill.\n",
        )
        .unwrap();
        let (mut host, core) = UnixStream::pair().unwrap();
        host.set_read_timeout(Some(Duration::from_secs(5))).unwrap();
        let worker = thread::spawn(move || {
            serve_with_private(
                channel(core),
                PreSessionWorkGrants::default(),
                CancellationToken::new(),
                None,
                Some(account),
                WorkRootRevocation::default(),
            )
            .unwrap();
        });
        let response = exchange(
            &mut host,
            &json!({"v":1,"id":"import","op":"import_skill","path":source}),
        );
        assert_eq!(response["ok"], true);
        assert_eq!(response["data"]["status"], "added");
        assert_eq!(
            exchange(
                &mut host,
                &json!({"v":1,"id":"again","op":"import_skill","path":source})
            )["data"]["status"],
            "exists"
        );
        assert_eq!(
            exchange(
                &mut host,
                &json!({"v":1,"id":"remove","op":"remove_skill","name":"example"})
            )["data"]["status"],
            "removed"
        );
        assert_eq!(
            exchange(
                &mut host,
                &json!({"v":1,"id":"invalid","op":"remove_skill","name":"../library"})
            )["code"],
            "skill-path"
        );
        assert!(source.join("SKILL.md").exists());
        drop(host);
        worker.join().unwrap();
    }

    #[cfg(all(target_os = "linux", target_arch = "x86_64"))]
    #[test]
    #[cfg(feature = "coding")]
    fn revoking_or_closing_host_fd_cancels_model_shell_and_waits_for_cleanup() {
        use linden_desktop_tools::shell::{ShellEnvironment, ShellRunner};
        use linden_tool_api::NeverCancel;
        use std::time::{Duration, Instant};

        for explicit_revoke in [true, false] {
            let fixture = tempfile::tempdir().unwrap();
            let work = fixture.path().join("work");
            std::fs::create_dir(&work).unwrap();
            let grants = PreSessionWorkGrants::default();
            let registry = ShellLeaseRegistry::default();
            let (mut host, core) = UnixStream::pair().unwrap();
            host.set_read_timeout(Some(Duration::from_secs(5))).unwrap();
            let worker_grants = grants.clone();
            let worker_registry = registry.clone();
            let worker = thread::spawn(move || {
                serve_with_private(
                    channel(core),
                    worker_grants,
                    CancellationToken::new(),
                    None,
                    None,
                    WorkRootRevocation {
                        pty: None,
                        shell: worker_registry,
                    },
                )
                .unwrap()
            });
            let id = Uuid::new_v4();
            assert_eq!(
                exchange(
                    &mut host,
                    &json!({"v":1,"id":"grant","op":"grant_work_root","lease_id":id.to_string(),"path":work})
                )["ok"],
                true
            );
            let lease = registry.lease_for(&id.to_string(), &work).unwrap();
            let runner =
                ShellRunner::from_lease(lease, ShellEnvironment::from_host_snapshot("{}").unwrap());
            let command = "printf ready > marker; sleep 30; printf late > after";
            let approved = runner
                .approval_payload(command, Duration::from_secs(40))
                .unwrap();
            let execution = thread::spawn(move || {
                runner.run_approved(command, Duration::from_secs(40), &approved, &NeverCancel)
            });
            let start = Instant::now();
            while !work.join("marker").exists() && start.elapsed() < Duration::from_secs(3) {
                thread::sleep(Duration::from_millis(5));
            }
            assert!(
                work.join("marker").exists(),
                "sandbox command did not start"
            );
            if explicit_revoke {
                assert_eq!(
                    exchange(
                        &mut host,
                        &json!({"v":1,"id":"revoke","op":"revoke_work_root","lease_id":id.to_string()})
                    )["ok"],
                    true
                );
            } else {
                host.shutdown(std::net::Shutdown::Both).unwrap();
            }
            let result = execution.join().unwrap();
            assert!(result.is_err(), "revoked shell must not succeed");
            assert!(!work.join("after").exists());
            assert!(registry.lease_for(&id.to_string(), &work).is_none());
            assert_eq!(grants.current_grant(&work), None);
            drop(host);
            worker.join().unwrap();
        }
    }

    #[test]
    fn ready_frame_comes_first_and_end_of_input_is_seen_behind_queued_frames() {
        let (mut host, core) = UnixStream::pair().unwrap();
        let mut engine = channel(core);
        engine.announce_ready("http://127.0.0.1:1").unwrap();
        let mut header = [0u8; 4];
        host.read_exact(&mut header).unwrap();
        let mut frame = vec![0; u32::from_be_bytes(header) as usize];
        host.read_exact(&mut frame).unwrap();
        let ready: Value = serde_json::from_slice(&frame).unwrap();
        assert_eq!(
            ready,
            json!({"v":1,"op":"ready","url":"http://127.0.0.1:1"})
        );
        // Two frames sent, then the host closes: the first is still handled,
        // but the channel already knows the host is gone.
        for id in ["one", "two"] {
            let bytes = serde_json::to_vec(&json!({"id":id})).unwrap();
            host.write_all(&(bytes.len() as u32).to_be_bytes()).unwrap();
            host.write_all(&bytes).unwrap();
        }
        host.shutdown(std::net::Shutdown::Write).unwrap();
        let cancel = CancellationToken::new();
        let first = read_frame(&mut engine, &cancel).unwrap().unwrap();
        assert_eq!(
            serde_json::from_slice::<Value>(&first).unwrap()["id"],
            "one"
        );
        let deadline = std::time::Instant::now() + Duration::from_secs(5);
        while engine.peer_live() && std::time::Instant::now() < deadline {
            thread::sleep(Duration::from_millis(5));
        }
        assert!(!engine.peer_live());
        assert!(read_frame(&mut engine, &cancel).unwrap().is_some());
        assert!(read_frame(&mut engine, &cancel).unwrap().is_none());
    }

    #[cfg(not(feature = "coding"))]
    #[test]
    fn chat_build_refuses_work_roots() {
        let temp = tempfile::tempdir().unwrap();
        let grants = PreSessionWorkGrants::default();
        let (mut host, core) = UnixStream::pair().unwrap();
        let copy = grants.clone();
        let worker = thread::spawn(move || serve(channel(core), copy, CancellationToken::new()));
        let grant = json!({"v":1,"id":"g","op":"grant_work_root","lease_id":Uuid::new_v4().to_string(),"path":temp.path()});
        assert_eq!(exchange(&mut host, &grant)["code"], "coding_unavailable");
        assert!(grants.current_grant(temp.path()).is_none());
        drop(host);
        let _ = worker.join().unwrap();
    }

    #[cfg(feature = "coding")]
    #[test]
    fn invalid_or_truncated_frame_revokes_connection_leases() {
        use std::net::Shutdown;
        for truncate in [false, true] {
            let temp = tempfile::tempdir().unwrap();
            let work = temp.path().join("work");
            std::fs::create_dir(&work).unwrap();
            let grants = PreSessionWorkGrants::default();
            let (mut host, core) = UnixStream::pair().unwrap();
            let copy = grants.clone();
            let worker =
                thread::spawn(move || serve(channel(core), copy, CancellationToken::new()));
            let grant = json!({"v":1,"id":"g","op":"grant_work_root","lease_id":Uuid::new_v4().to_string(),"path":work});
            assert_eq!(exchange(&mut host, &grant)["ok"], true);
            assert!(grants.current_grant(&work).is_some());
            if truncate {
                host.write_all(&8u32.to_be_bytes()).unwrap();
                host.write_all(b"{}").unwrap();
                host.shutdown(Shutdown::Write).unwrap();
            } else {
                host.write_all(&((MAX_FRAME as u32) + 1).to_be_bytes())
                    .unwrap();
            }
            assert!(worker.join().unwrap().is_err());
            assert!(grants.current_grant(&work).is_none());
        }
    }

    #[cfg(feature = "coding")]
    #[test]
    fn lease_is_exact_revocable_and_connection_scoped() {
        let temp = tempfile::tempdir().unwrap();
        let work = temp.path().join("work");
        std::fs::create_dir(&work).unwrap();
        let grants = PreSessionWorkGrants::default();
        let (mut host, core) = UnixStream::pair().unwrap();
        let copy = grants.clone();
        let worker =
            thread::spawn(move || serve(channel(core), copy, CancellationToken::new()).unwrap());
        let first = Uuid::new_v4();
        let grant = json!({"v":1,"id":"one","op":"grant_work_root","lease_id":first.to_string(),"path":work});
        assert_eq!(exchange(&mut host, &grant)["ok"], true);
        assert!(grants.current_grant(&work).is_some());
        assert_eq!(exchange(&mut host, &grant)["code"], "lease_conflict");
        let bad = json!({"v":1,"id":"bad","op":"grant_work_root","lease_id":Uuid::new_v4().to_string(),"path":work.join("..")});
        assert_eq!(exchange(&mut host, &bad)["code"], "invalid_path");
        let revoke = json!({"v":1,"id":"two","op":"revoke_work_root","lease_id":first.to_string()});
        assert_eq!(exchange(&mut host, &revoke)["ok"], true);
        assert!(grants.current_grant(&work).is_none());
        let second = Uuid::new_v4();
        let again = json!({"v":1,"id":"three","op":"grant_work_root","lease_id":second.to_string(),"path":work});
        assert_eq!(exchange(&mut host, &again)["ok"], true);
        drop(host);
        worker.join().unwrap();
        assert!(grants.current_grant(&work).is_none());
    }
}
