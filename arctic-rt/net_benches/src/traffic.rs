use std::io::{self, Read, Write};
use std::net::{Shutdown, TcpStream};
use std::process;
use std::sync::mpsc;
use std::thread::{self, Builder};
use std::time::Duration;

use anyhow::{Context, Result, anyhow, ensure};

use serde::de::DeserializeOwned;
use serde_json::Value;

use crate::{HalfClose, ProxyProfile, SOCKET_TIMEOUT_SECS, Traffic, parameters};

pub const TIMEOUT: Duration = Duration::from_secs(SOCKET_TIMEOUT_SECS);

pub fn run_loadgen<T: DeserializeOwned>(run: impl FnOnce(T) -> Result<Value>) -> Result<()> {
    // Stop generating traffic if the orchestrator disconnects.
    Builder::new().spawn(|| {
        let _ = io::stdin().read(&mut [0]);
        process::exit(1);
    })?;

    writeln!(io::stdout(), "{}", run(parameters()?)?)?;
    Ok(())
}

pub fn wait_for_start(ready: mpsc::Sender<mpsc::Sender<()>>) -> Result<()> {
    let (start, signal) = mpsc::channel();
    ready.send(start)?;
    drop(ready);
    signal.recv()?;
    Ok(())
}

pub fn configure(stream: &TcpStream) -> Result<()> {
    stream.set_nodelay(true)?;
    stream.set_read_timeout(Some(TIMEOUT))?;
    stream.set_write_timeout(Some(TIMEOUT))?;
    Ok(())
}

// A request consists of one repeated byte. Its complement identifies the response.
#[derive(Debug)]
pub struct PendingRequest {
    remaining: usize,
    tag: Option<u8>,
}

impl PendingRequest {
    pub fn new(spec: HalfClose) -> Self {
        Self {
            remaining: spec.request_bytes,
            tag: None,
        }
    }

    pub fn consume(&mut self, bytes: &[u8]) -> Result<()> {
        ensure!(bytes.len() <= self.remaining, "trailing request data");
        let first = bytes.first().context("empty request chunk")?;
        let tag = *self.tag.get_or_insert(*first);

        ensure!(
            bytes.iter().all(|&byte| byte == tag),
            "invalid request data"
        );

        self.remaining -= bytes.len();
        Ok(())
    }

    pub fn finish(self) -> Result<u8> {
        ensure!(self.remaining == 0, "truncated half-close request");
        Ok(!self.tag.context("empty half-close request")?)
    }
}

impl Traffic {
    pub fn has_upload(self) -> bool {
        self.profile != ProxyProfile::SlowClient
    }

    pub fn has_download(self) -> bool {
        self.profile != ProxyProfile::SlowUpstream
    }

    fn send(self, mut stream: &TcpStream, tag: u8) -> Result<()> {
        let mut data = vec![tag; self.profile.payload_bytes()];

        for seq in 0..self.chunks {
            data[..4].copy_from_slice(&seq.to_be_bytes());
            stream.write_all(&data)?;
        }

        Ok(())
    }

    fn receive(self, mut stream: &TcpStream, tag: u8) -> Result<()> {
        let mut expected = vec![tag; self.profile.payload_bytes()];
        let mut data = vec![0; expected.len()];

        for seq in 0..self.chunks {
            if self.profile != ProxyProfile::FullDuplex {
                thread::sleep(Duration::from_micros(self.slow_read_us));
            }

            expected[..4].copy_from_slice(&seq.to_be_bytes());
            stream.read_exact(&mut data)?;
            ensure!(data == expected, "invalid stream chunk {seq}");
        }

        Ok(())
    }

    // The two senders never wait for a reply in the middle of a full-duplex transfer.
    fn exchange(self, stream: &TcpStream, is_client: bool) -> Result<()> {
        let (has_send, has_receive, tag) = if is_client {
            (self.has_upload(), self.has_download(), 0x55)
        } else {
            (self.has_download(), self.has_upload(), 0xaa)
        };

        let send = || -> Result<()> {
            if has_send {
                self.send(stream, tag)?;
            }

            if is_client {
                stream.shutdown(Shutdown::Write)?;
            }

            Ok(())
        };

        if !has_receive {
            return send();
        }

        if !has_send {
            send()?;
            return self.receive(stream, !tag);
        }

        thread::scope(|scope| {
            let sender = Builder::new().spawn_scoped(scope, send)?;
            self.receive(stream, !tag)?;
            sender
                .join()
                .map_err(|_| anyhow!("stream sender panicked"))?
        })
    }

    pub fn client(self, mut stream: &TcpStream) -> Result<()> {
        stream.write_all(b"S")?;
        self.exchange(stream, true)?;

        // The acknowledgement proves the upstream consumed the upload, not just the proxy.
        let mut ack = [0];
        stream.read_exact(&mut ack)?;
        ensure!(ack == *b"K", "invalid upstream acknowledgement");
        ensure!(stream.read(&mut ack)? == 0, "trailing upstream data");
        Ok(())
    }

    pub fn upstream(self, mut stream: &TcpStream) -> Result<()> {
        let mut command = [0];
        stream.read_exact(&mut command)?;
        ensure!(command == *b"S", "invalid stream command");
        self.exchange(stream, false)?;
        ensure!(stream.read(&mut command)? == 0, "trailing client data");
        stream.write_all(b"K")?;
        stream.shutdown(Shutdown::Write)?;
        Ok(())
    }
}

pub fn process_cpu() -> Result<Duration> {
    let mut time = libc::timespec {
        tv_sec: 0,
        tv_nsec: 0,
    };

    // SAFETY: clock_gettime writes to a valid timespec and retains no pointer.
    if unsafe { libc::clock_gettime(libc::CLOCK_PROCESS_CPUTIME_ID, &mut time) } != 0 {
        return Err(io::Error::last_os_error().into());
    }

    Ok(Duration::new(time.tv_sec as u64, time.tv_nsec as u32))
}
