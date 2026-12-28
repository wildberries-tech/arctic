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
}

impl ProxyProfile {
    pub const ALL: [Self; 5] = [
        Self::SmallPackets,
        Self::LargePackets,
        Self::FullDuplex,
        Self::SlowClient,
        Self::SlowUpstream,
    ];

    pub fn payload_bytes(self) -> usize {
        match self {
            Self::SmallPackets => 64,
            Self::LargePackets => 64 * 1024,
            _ => 16 * 1024,
        }
    }

    pub fn is_streaming(self) -> bool {
        !matches!(self, Self::SmallPackets | Self::LargePackets)
    }
}

#[derive(Debug, Clone, Copy, Serialize, Deserialize)]
pub struct Traffic {
    pub profile: ProxyProfile,
    pub slow_read_us: u64,
    pub chunks: u32,
}

#[derive(Debug, Serialize, Deserialize)]
pub struct Upstream {
    pub address: SocketAddr,
    pub traffic: Traffic,
}

#[derive(Debug, Serialize, Deserialize)]
pub struct TcpServer {
    pub address: SocketAddr,
    pub runtime: Runtime,
    pub upstream: Option<SocketAddr>,
}

#[derive(Debug, Clone, Copy, Serialize, Deserialize)]
pub struct ChurnLoad {
    pub address: SocketAddr,
    pub connections: usize,
    pub cycles_per_client: u32,
    pub payload_bytes: usize,
}

#[derive(Debug, Serialize, Deserialize)]
pub struct EchoLoad {
    pub address: SocketAddr,
    pub connections: usize,
    pub requests_per_connection: u32,
    pub payload_bytes: usize,
    #[serde(default)]
    pub streaming_echo: bool,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub traffic: Option<Traffic>,
}

#[cfg(feature = "workers")]
pub mod traffic;

pub fn parameters<T: DeserializeOwned>() -> Result<T> {
    let json = env::args_os().nth(1).context("missing worker parameters")?;
    let json = json.to_str().context("worker parameters are not UTF-8")?;
    Ok(serde_json::from_str(json)?)
}
