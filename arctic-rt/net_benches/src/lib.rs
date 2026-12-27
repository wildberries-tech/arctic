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

#[derive(Debug, Serialize, Deserialize)]
pub struct EchoServer {
    pub address: SocketAddr,
    pub runtime: Runtime,
}

#[derive(Debug, Serialize, Deserialize)]
pub struct EchoLoad {
    pub address: SocketAddr,
    pub connections: usize,
    pub requests_per_connection: u32,
    pub payload_bytes: usize,
}

pub fn parameters<T: DeserializeOwned>() -> Result<T> {
    let json = env::args_os().nth(1).context("missing worker parameters")?;
    let json = json.to_str().context("worker parameters are not UTF-8")?;
    Ok(serde_json::from_str(json)?)
}
