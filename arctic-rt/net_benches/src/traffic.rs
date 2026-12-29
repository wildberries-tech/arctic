use std::io::{self, Read, Write};
use std::net::{Shutdown, TcpStream};
use std::thread::{self, Builder};
use std::time::{Duration, Instant};

use anyhow::{Context, Result, anyhow, ensure};
use tokio::io::{AsyncReadExt, AsyncWriteExt};
use tokio::net::TcpStream as AsyncTcpStream;
use tokio::time::sleep;

use crate::loadgen::timed;
use crate::{HalfClose, ProxyProfile, SOCKET_TIMEOUT_SECS, Traffic};

pub const TIMEOUT: Duration = Duration::from_secs(SOCKET_TIMEOUT_SECS);

// Echo protocols reserve these bytes until the first measured TCP sequence or in the UDP client ID.
pub const TCP_WARMUP: u8 = 0xff;
pub const TCP_WARMUP_END: u8 = 0xfe;
pub const UDP_WARMUP: u8 = 0x80;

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

    fn exchange(self, stream: &TcpStream) -> Result<()> {
        if !self.has_upload() {
            return self.send(stream, 0xaa);
        }

        if !self.has_download() {
            return self.receive(stream, 0x55);
        }

        thread::scope(|scope| {
            let sender = Builder::new().spawn_scoped(scope, || self.send(stream, 0xaa))?;
            self.receive(stream, 0x55)?;

            sender
                .join()
                .map_err(|_| anyhow!("stream sender panicked"))?
        })
    }

    async fn exchange_client(self, stream: &mut AsyncTcpStream, is_warmup: bool) -> Result<()> {
        let (mut reader, mut writer) = stream.split();
        let size = self.profile.payload_bytes();

        let send = async {
            if self.has_upload() {
                let mut data = vec![0x55; size];

                for seq in 0..self.chunks {
                    data[..4].copy_from_slice(&seq.to_be_bytes());
                    timed(writer.write_all(&data)).await?;
                }
            }

            if !is_warmup {
                timed(writer.shutdown()).await?;
            }

            Ok(())
        };

        let receive = async {
            if self.has_download() {
                let mut expected = vec![0xaa; size];
                let mut data = vec![0; size];

                for seq in 0..self.chunks {
                    if self.profile == ProxyProfile::SlowClient {
                        sleep(Duration::from_micros(self.slow_read_us)).await;
                    }

                    expected[..4].copy_from_slice(&seq.to_be_bytes());
                    timed(reader.read_exact(&mut data)).await?;
                    ensure!(data == expected, "invalid stream chunk {seq}");
                }
            }

            Ok::<_, anyhow::Error>(())
        };

        tokio::try_join!(send, receive)?;
        Ok(())
    }

    // Count one block per sequence number, even when both peers send it.
    pub async fn warmup_client(self, stream: &mut AsyncTcpStream) -> Result<u64> {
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
            timed(stream.write_all(&[batch])).await?;

            if self.profile.is_streaming() {
                let traffic = Self {
                    chunks: u32::from(batch),
                    ..self
                };

                traffic.exchange_client(stream, true).await?;
                timed(stream.read_exact(&mut ack)).await?;
                ensure!(ack == [batch], "invalid warmup batch acknowledgement");
            } else {
                frame.fill(0x55);
                timed(stream.write_all(&frame)).await?;
                timed(stream.read_exact(&mut frame)).await?;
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
        timed(stream.write_all(&[0])).await?;
        timed(stream.read_exact(&mut ack)).await?;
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
                let traffic = Self {
                    chunks: u32::from(batch),
                    ..self
                };

                traffic.exchange(stream)?;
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

    pub async fn client(self, stream: &mut AsyncTcpStream) -> Result<()> {
        timed(stream.write_all(b"S")).await?;
        self.exchange_client(stream, false).await?;

        // The acknowledgement proves the upstream consumed the upload, not just the proxy.
        let mut ack = [0];
        timed(stream.read_exact(&mut ack)).await?;
        ensure!(ack == *b"K", "invalid upstream acknowledgement");
        ensure!(
            timed(stream.read(&mut ack)).await? == 0,
            "trailing upstream data"
        );
        Ok(())
    }

    pub fn upstream(self, mut stream: &TcpStream) -> Result<()> {
        let mut command = [0];
        stream.read_exact(&mut command)?;
        ensure!(command == *b"S", "invalid stream command");
        self.exchange(stream)?;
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
