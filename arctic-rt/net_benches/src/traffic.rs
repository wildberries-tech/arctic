use std::io::{self, Read, Write};
use std::net::{Shutdown, TcpStream};
use std::process;
use std::sync::mpsc;
use std::thread::{self, Builder};
use std::time::{Duration, Instant};

use anyhow::{Context, Result, anyhow, ensure};

use serde::de::DeserializeOwned;
use serde_json::Value;

use crate::{HalfClose, ProxyProfile, SOCKET_TIMEOUT_SECS, Traffic, parameters};

pub const TIMEOUT: Duration = Duration::from_secs(SOCKET_TIMEOUT_SECS);

// Echo protocols reserve these bytes until the first measured TCP sequence or in the UDP client ID.
pub const TCP_WARMUP: u8 = 0xff;
pub const TCP_WARMUP_END: u8 = 0xfe;
pub const UDP_WARMUP: u8 = 0x80;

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
    fn exchange(
        mut self,
        stream: &TcpStream,
        is_client: bool,
        warmup_batch: Option<u8>,
    ) -> Result<()> {
        if let Some(batch) = warmup_batch {
            self.chunks = u32::from(batch);
        }
        let (has_send, has_receive, tag) = if is_client {
            (self.has_upload(), self.has_download(), 0x55)
        } else {
            (self.has_download(), self.has_upload(), 0xaa)
        };

        let send = || -> Result<()> {
            if has_send {
                self.send(stream, tag)?;
            }

            if is_client && warmup_batch.is_none() {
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

    // Count one block per sequence number, even when both peers send it.
    pub fn warmup_client(self, mut stream: &TcpStream) -> Result<u64> {
        if self.warmup_ms == 0 || self.profile == ProxyProfile::HalfClose {
            return Ok(0);
        }

        // Limit the planned read delay of a slow batch to 8 ms or one slow read.
        let batch = match self.profile {
            ProxyProfile::FullDuplex => 32,
            ProxyProfile::SlowClient | ProxyProfile::SlowUpstream => {
                (8_000 / self.slow_read_us.max(1)).clamp(1, 32) as u8
            }
            _ => 1,
        };

        let mut frame = self.warmup_echo_frame();
        let duration = Duration::from_millis(self.warmup_ms);
        let start = Instant::now();
        let mut blocks = 0;
        let mut ack = [0];

        loop {
            stream.write_all(&[batch])?;

            if self.profile.is_streaming() {
                self.exchange(stream, true, Some(batch))?;
                stream.read_exact(&mut ack)?;
                ensure!(ack == [batch], "invalid warmup batch acknowledgement");
            } else {
                frame.fill(0x55);
                stream.write_all(&frame)?;
                stream.read_exact(&mut frame)?;
                ensure!(
                    frame.iter().all(|&byte| byte == 0x55),
                    "invalid warmup echo"
                );
            }

            blocks += u64::from(batch);

            if start.elapsed() >= duration {
                break;
            }
        }

        // A zero count ends warmup. Wait until the upstream has consumed it.
        stream.write_all(&[0])?;
        stream.read_exact(&mut ack)?;
        ensure!(ack == [0], "invalid warmup end acknowledgement");
        Ok(blocks)
    }

    pub fn warmup_upstream(self, mut stream: &TcpStream) -> Result<()> {
        if self.warmup_ms == 0 || self.profile == ProxyProfile::HalfClose {
            return Ok(());
        }

        let mut frame = self.warmup_echo_frame();
        let mut count = [0];

        loop {
            stream.read_exact(&mut count)?;
            let [batch] = count;

            if batch == 0 {
                stream.write_all(&count)?;
                return Ok(());
            }

            if self.profile.is_streaming() {
                self.exchange(stream, false, Some(batch))?;
                stream.write_all(&count)?;
            } else {
                ensure!(batch == 1, "invalid warmup echo count");
                stream.read_exact(&mut frame)?;
                stream.write_all(&frame)?;
            }
        }
    }

    fn warmup_echo_frame(self) -> Vec<u8> {
        if self.profile.is_streaming() {
            Vec::new()
        } else {
            vec![0; self.profile.payload_bytes()]
        }
    }

    pub fn client(self, mut stream: &TcpStream) -> Result<()> {
        stream.write_all(b"S")?;
        self.exchange(stream, true, None)?;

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
        self.exchange(stream, false, None)?;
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
