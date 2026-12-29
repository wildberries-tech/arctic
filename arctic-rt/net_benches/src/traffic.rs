use std::io;
use std::net::TcpStream as BlockingTcpStream;
use std::time::{Duration, Instant};

use anyhow::{Context, Result, ensure};
use tokio::io::{AsyncReadExt, AsyncWriteExt};
use tokio::net::TcpStream;
use tokio::time::sleep;

use crate::loadgen::timed;
use crate::{HalfClose, ProxyProfile, SOCKET_TIMEOUT_SECS, Traffic};

pub const TIMEOUT: Duration = Duration::from_secs(SOCKET_TIMEOUT_SECS);

// Echo protocols reserve these bytes until the first measured TCP sequence or in the UDP client ID.
pub const TCP_WARMUP: u8 = 0xff;
pub const TCP_WARMUP_END: u8 = 0xfe;
pub const UDP_WARMUP: u8 = 0x80;

pub fn configure(stream: &BlockingTcpStream) -> Result<()> {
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

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum Peer {
    Client,
    Upstream,
}

impl Traffic {
    pub fn has_upload(self) -> bool {
        self.profile != ProxyProfile::SlowClient
    }

    pub fn has_download(self) -> bool {
        self.profile != ProxyProfile::SlowUpstream
    }

    async fn exchange(self, stream: &mut TcpStream, peer: Peer, is_warmup: bool) -> Result<()> {
        let (has_send, has_receive, tag) = match peer {
            Peer::Client => (self.has_upload(), self.has_download(), 0x55_u8),
            Peer::Upstream => (self.has_download(), self.has_upload(), 0xaa_u8),
        };

        let (mut reader, mut writer) = stream.split();
        let size = self.profile.payload_bytes();

        let send = async {
            if has_send {
                let mut data = vec![tag; size];

                for seq in 0..self.chunks {
                    data[..4].copy_from_slice(&seq.to_be_bytes());
                    timed(writer.write_all(&data)).await?;
                }
            }

            if !is_warmup && peer == Peer::Client {
                timed(writer.shutdown()).await?;
            }

            Ok(())
        };

        let receive = async {
            if has_receive {
                let mut expected = vec![!tag; size];
                let mut data = vec![0; size];

                for seq in 0..self.chunks {
                    if self.profile != ProxyProfile::FullDuplex {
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
    pub async fn warmup_client(self, stream: &mut TcpStream) -> Result<u64> {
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

                traffic.exchange(stream, Peer::Client, true).await?;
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

    pub async fn warmup_upstream(self, stream: &mut TcpStream) -> Result<()> {
        if self.warmup_ms == 0 || self.profile == ProxyProfile::HalfClose {
            return Ok(());
        }

        let mut frame = self.warmup_echo_frame();
        let mut count = [0];

        loop {
            timed(stream.read_exact(&mut count)).await?;
            let [batch] = count;

            if batch == 0 {
                timed(stream.write_all(&count)).await?;
                return Ok(());
            }

            if self.profile.is_streaming() {
                let traffic = Self {
                    chunks: u32::from(batch),
                    ..self
                };

                traffic.exchange(stream, Peer::Upstream, true).await?;
                timed(stream.write_all(&count)).await?;
            } else {
                ensure!(batch == 1, "invalid warmup echo count");
                timed(stream.read_exact(&mut frame)).await?;
                timed(stream.write_all(&frame)).await?;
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

    pub async fn client(self, stream: &mut TcpStream) -> Result<()> {
        timed(stream.write_all(b"S")).await?;
        self.exchange(stream, Peer::Client, false).await?;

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

    pub async fn upstream(self, stream: &mut TcpStream) -> Result<()> {
        let mut command = [0];
        timed(stream.read_exact(&mut command)).await?;
        ensure!(command == *b"S", "invalid stream command");
        self.exchange(stream, Peer::Upstream, false).await?;

        ensure!(
            timed(stream.read(&mut command)).await? == 0,
            "trailing client data"
        );

        timed(stream.write_all(b"K")).await?;
        timed(stream.shutdown()).await?;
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
