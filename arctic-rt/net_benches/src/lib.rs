use std::env;
use std::net::SocketAddr;

use anyhow::{Context, Result};
use serde::de::DeserializeOwned;
use serde::{Deserialize, Serialize};

#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "kebab-case")]
pub enum Runtime {
    Arctic,
    Tokio,
    TokioUring,
    Monoio,
    Glommio,
    Compio,
    Smol,
}

impl Runtime {
    pub const ALL: [Self; 7] = [
        Self::Arctic,
        Self::Tokio,
        Self::TokioUring,
        Self::Monoio,
        Self::Glommio,
        Self::Compio,
        Self::Smol,
    ];
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum ProxyProfile {
    SmallPackets,
    LargePackets,
    FullDuplex,
    SlowClient,
    SlowUpstream,
    HalfClose,
}

impl ProxyProfile {
    pub const ALL: [Self; 6] = [
        Self::SmallPackets,
        Self::LargePackets,
        Self::FullDuplex,
        Self::SlowClient,
        Self::SlowUpstream,
        Self::HalfClose,
    ];

    pub fn payload_bytes(self) -> usize {
        match self {
            Self::SmallPackets => 64,
            Self::LargePackets => 64 * 1024,
            Self::HalfClose => HalfClose::PROXY.request_bytes,
            _ => 16 * 1024,
        }
    }

    pub fn is_streaming(self) -> bool {
        matches!(
            self,
            Self::FullDuplex | Self::SlowClient | Self::SlowUpstream
        )
    }
}

#[derive(Debug, Clone, Copy, Serialize, Deserialize)]
pub struct Traffic {
    #[serde(default)]
    pub warmup_ms: u64,
    pub profile: ProxyProfile,
    pub slow_read_us: u64,
    pub chunks: u32,
}

#[derive(Debug, Serialize, Deserialize)]
pub struct Upstream {
    pub upstream_threads: usize,
    pub address: SocketAddr,
    pub traffic: Traffic,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
pub struct HalfClose {
    pub request_bytes: usize,
    pub response_bytes: usize,
}

impl HalfClose {
    pub const PROXY: Self = Self {
        request_bytes: 4096,
        response_bytes: 65536,
    };
}

#[derive(Debug, Clone, Copy, Serialize, Deserialize)]
pub struct TcpServer {
    pub address: SocketAddr,
    pub runtime: Runtime,
    #[serde(default)]
    pub is_abrupt: bool,
    pub upstream: Option<SocketAddr>,
    pub half_close: Option<HalfClose>,
}

#[derive(Debug, Serialize, Deserialize)]
pub struct UdpServer {
    pub address: SocketAddr,
    pub runtime: Runtime,
    pub payload_bytes: usize,
}

#[derive(Debug, Clone, Copy, Serialize, Deserialize)]
pub struct UdpLoad {
    #[serde(default)]
    pub warmup_ms: u64,
    pub address: SocketAddr,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub local: Option<SocketAddr>,
    pub clients: usize,
    pub requests_per_client: u32,
    pub payload_bytes: usize,
    pub timeout_ms: u64,
}

#[derive(Debug, Serialize, Deserialize)]
pub struct IdleLoad {
    #[serde(default)]
    pub warmup_ms: u64,
    pub address: SocketAddr,
    pub connections: usize,
}

#[derive(Debug, Clone, Copy, Serialize, Deserialize)]
pub struct ChurnLoad {
    #[serde(default)]
    pub warmup_ms: u64,
    pub address: SocketAddr,
    pub connections: usize,
    pub cycles_per_client: u32,
    #[serde(default)]
    pub is_abrupt: bool,
    pub payload_bytes: usize,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub response_bytes: Option<usize>,
}

#[derive(Debug, Clone, Copy, Serialize, Deserialize)]
pub struct EchoLoad {
    #[serde(default)]
    pub warmup_ms: u64,
    pub address: SocketAddr,
    pub connections: usize,
    pub requests_per_connection: u32,
    pub payload_bytes: usize,
    #[serde(default)]
    pub streaming_echo: bool,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub traffic: Option<Traffic>,
}

#[derive(Debug, Clone, Copy, Serialize, Deserialize)]
pub struct Burst {
    pub size: u32,
    pub gap_us: u64,
}

impl Burst {
    pub fn count(self, datagrams: u32) -> Result<u32> {
        anyhow::ensure!(self.size >= 2, "burst_size must be at least 2");

        anyhow::ensure!(
            (1..=60_000_000).contains(&self.gap_us),
            "gap_us must be 1..=60000000"
        );

        anyhow::ensure!(
            datagrams.is_multiple_of(self.size),
            "datagrams must be a multiple of burst_size"
        );

        let count = datagrams / self.size;

        anyhow::ensure!(
            (2..=1_000_000).contains(&count),
            "UDP burst requires 2..=1000000 bursts"
        );

        Ok(count)
    }
}

#[derive(Debug, Clone, Copy, Serialize, Deserialize)]
pub struct UdpFlow {
    pub streams: usize,
    pub rate_pps: usize,
    #[serde(default)]
    pub warmup_ms: u64,
    pub local: SocketAddr,
    pub peer: SocketAddr,
    pub payload_bytes: usize,
    pub datagrams: u32,
    pub tag: u32,
    pub is_sender: bool,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub burst: Option<Burst>,
}

impl UdpFlow {
    pub fn validate(self) -> Result<()> {
        anyhow::ensure!(
            (1..=1024).contains(&self.streams),
            "streams must be 1..=1024"
        );

        anyhow::ensure!(
            self.rate_pps <= 1_000_000_000,
            "UDP rate exceeds 1 billion packets/s"
        );

        anyhow::ensure!(
            (8..=65507).contains(&self.payload_bytes),
            "invalid UDP payload size"
        );

        anyhow::ensure!(
            (1..=100_000_000).contains(&self.datagrams),
            "invalid UDP datagram count"
        );

        let batches = match self.burst {
            Some(burst) => burst.count(self.datagrams)?,
            None => self.datagrams,
        };

        anyhow::ensure!(
            batches as usize >= self.streams,
            "need at least one datagram or complete burst per stream"
        );

        client_address(self.local, self.streams - 1)?;
        client_address(self.peer, self.streams - 1)?;
        Ok(())
    }
}

#[derive(Debug, Serialize, Deserialize)]
pub struct UdpFlowServer {
    pub runtime: Runtime,
    #[serde(flatten)]
    pub flow: UdpFlow,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum SendMode {
    Send,
    SendZc,
}

impl SendMode {
    pub fn name(self) -> &'static str {
        match self {
            Self::Send => "send",
            Self::SendZc => "send_zc",
        }
    }
}

#[derive(Debug, Clone, Copy, Serialize, Deserialize)]
pub struct SendLoad {
    #[serde(default)]
    pub warmup_ms: u64,
    pub address: SocketAddr,
    pub connections: usize,
    pub bytes_per_connection: usize,
    pub payload_bytes: usize,
    pub mode: SendMode,
}

#[derive(Debug, Clone, Copy, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum MultiWork {
    Tcp,
    Udp { peer: SocketAddr, clients: usize },
}

#[derive(Debug, Clone, Copy, Serialize, Deserialize)]
pub struct MultiServer {
    pub address: SocketAddr,
    pub work: MultiWork,
    pub is_multi: bool,
    pub payload_bytes: usize,
}

pub fn client_address(mut address: SocketAddr, index: usize) -> Result<SocketAddr> {
    let port = address
        .port()
        .checked_add(u16::try_from(index)?)
        .context("UDP port range overflow")?;

    address.set_port(port);
    Ok(address)
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum BufferMode {
    Plain,
    Provided,
    PlainReadWrite,
    Fixed,
}

impl BufferMode {
    pub fn name(self) -> &'static str {
        match self {
            Self::Plain | Self::PlainReadWrite => "plain",
            Self::Provided => "provided",
            Self::Fixed => "fixed",
        }
    }
}

#[derive(Debug, Clone, Copy, Serialize, Deserialize)]
pub struct BufferServer {
    pub address: SocketAddr,
    pub connections: usize,
    pub buffer_bytes: usize,
    pub mode: BufferMode,
}

pub const DEFAULT_LOADGEN_THREADS: usize = 4;

pub fn validate_worker_threads(threads: usize, setting: &str) -> Result<()> {
    anyhow::ensure!((1..=256).contains(&threads), "{setting} must be in 1..=256");

    Ok(())
}

#[cfg(feature = "workers")]
pub mod loadgen;

pub const SOCKET_TIMEOUT_SECS: u64 = 10;
pub const TCP_BUFFER_BYTES: usize = 16 * 1024;
pub const ARCTIC_BACKLOG: usize = 1024;

#[cfg(feature = "workers")]
pub mod sockets;

#[cfg(feature = "workers")]
pub mod udp_flow;

#[cfg(feature = "workers")]
pub mod traffic;

pub fn parameters<T: DeserializeOwned>() -> Result<T> {
    let json = env::args_os().nth(1).context("missing worker parameters")?;
    let json = json.to_str().context("worker parameters are not UTF-8")?;
    Ok(serde_json::from_str(json)?)
}
