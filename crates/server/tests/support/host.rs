//! Test side of the engine's stdio host-control channel: the test process
//! holds the engine's stdin and stdout, exactly as a trusted host does.
#![allow(dead_code)]

use serde_json::Value;
use std::io::{self, Read, Write};
use std::process::{Child, ChildStdin, Command, Stdio};
use std::sync::mpsc::{self, Receiver, RecvTimeoutError};
use std::time::Duration;

pub struct Host {
    input: Option<ChildStdin>,
    output: Receiver<Vec<u8>>,
    pending: Vec<u8>,
    timeout: Duration,
}

/// Starts the engine with `--host-control stdio`, waits for its ready frame,
/// and returns the child, the channel, and the engine's HTTP base URL.
pub fn spawn(command: &mut Command) -> (Child, Host, String) {
    command
        .args(["--host-control", "stdio"])
        .stdin(Stdio::piped())
        .stdout(Stdio::piped());
    let mut child = command.spawn().unwrap();
    let input = child.stdin.take().unwrap();
    let mut stdout = child.stdout.take().unwrap();
    let (sender, output) = mpsc::channel();
    std::thread::spawn(move || {
        let mut buffer = [0u8; 8192];
        loop {
            match stdout.read(&mut buffer) {
                Ok(0) | Err(_) => return,
                Ok(read) => {
                    if sender.send(buffer[..read].to_vec()).is_err() {
                        return;
                    }
                }
            }
        }
    });
    let mut host = Host {
        input: Some(input),
        output,
        pending: Vec::new(),
        timeout: Duration::from_secs(10),
    };
    let ready = host.read_frame().expect("engine ready frame");
    assert_eq!(ready["v"], 1);
    assert_eq!(ready["op"], "ready");
    let url = ready["url"].as_str().expect("ready url").to_owned();
    host.timeout = Duration::from_secs(5);
    (child, host, url)
}

impl Host {
    pub fn set_read_timeout(&mut self, timeout: Option<Duration>) -> io::Result<()> {
        self.timeout = timeout.unwrap_or(Duration::from_secs(3600));
        Ok(())
    }

    /// Ends the engine's input; the engine revokes its leases and exits.
    pub fn close_input(&mut self) {
        self.input = None;
    }

    pub fn write_frame(&mut self, value: &Value) -> io::Result<()> {
        let bytes = serde_json::to_vec(value).unwrap();
        self.write_all(&(bytes.len() as u32).to_be_bytes())?;
        self.write_all(&bytes)
    }

    pub fn read_frame(&mut self) -> io::Result<Value> {
        let mut header = [0u8; 4];
        self.read_exact(&mut header)?;
        let mut frame = vec![0; u32::from_be_bytes(header) as usize];
        self.read_exact(&mut frame)?;
        serde_json::from_slice(&frame).map_err(io::Error::other)
    }

    pub fn exchange(&mut self, request: &Value) -> Value {
        self.write_frame(request).unwrap();
        self.read_frame().unwrap()
    }
}

impl Read for Host {
    fn read(&mut self, buffer: &mut [u8]) -> io::Result<usize> {
        if self.pending.is_empty() {
            match self.output.recv_timeout(self.timeout) {
                Ok(chunk) => self.pending = chunk,
                Err(RecvTimeoutError::Timeout) => {
                    return Err(io::Error::new(
                        io::ErrorKind::TimedOut,
                        "host control read timed out",
                    ))
                }
                Err(RecvTimeoutError::Disconnected) => return Ok(0),
            }
        }
        let read = buffer.len().min(self.pending.len());
        buffer[..read].copy_from_slice(&self.pending[..read]);
        self.pending.drain(..read);
        Ok(read)
    }
}

impl Write for Host {
    fn write(&mut self, buffer: &[u8]) -> io::Result<usize> {
        match self.input.as_mut() {
            Some(input) => input.write(buffer),
            None => Err(io::Error::from(io::ErrorKind::BrokenPipe)),
        }
    }

    fn flush(&mut self) -> io::Result<()> {
        match self.input.as_mut() {
            Some(input) => input.flush(),
            None => Ok(()),
        }
    }
}
