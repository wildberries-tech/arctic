use anyhow::{Result, ensure};
use common::proto::{
    BufferMode, BufferServer, EchoLoad, MultiServer, MultiWork, SendLoad, SendMode, UdpLoad,
    Workload,
};
use common::tcp::{validate_connections, validate_send, validate_uring_size};
use serde::Deserialize;

use super::{Planner, enabled, sizes, validate_list};

#[derive(Debug, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct SendZc {
    #[serde(default = "enabled")]
    pub(super) enabled: bool,
    port: u16,
    #[serde(deserialize_with = "sizes")]
    connections: Vec<usize>,
    bytes_per_connection: usize,
    #[serde(deserialize_with = "sizes")]
    payload_bytes: Vec<usize>,
}

impl SendZc {
    pub(super) fn expand(&self, planner: &mut Planner) -> Result<()> {
        validate_list(&self.connections, "concurrency level")?;
        validate_list(&self.payload_bytes, "send_zc payload size")?;

        let address = planner.server(self.port)?;
        let bytes = self.bytes_per_connection;
        let modes = [SendMode::Send, SendMode::SendZc];

        for &connections in &self.connections {
            for &payload_bytes in &self.payload_bytes {
                validate_send(connections, bytes, payload_bytes)?;

                let variants = modes.map(|mode| {
                    Workload::TcpSend(SendLoad {
                        warmup_ms: planner.warmup_ms,
                        address,
                        connections,
                        bytes_per_connection: bytes,
                        payload_bytes,
                        mode,
                    })
                });

                planner.group(variants);
            }
        }

        Ok(())
    }
}

#[derive(Debug, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct TcpMulti {
    #[serde(default = "enabled")]
    pub(super) enabled: bool,
    port: u16,
    #[serde(deserialize_with = "sizes")]
    connections: Vec<usize>,
    requests_per_connection: u32,
    #[serde(deserialize_with = "sizes")]
    payload_bytes: Vec<usize>,
}

impl TcpMulti {
    pub(super) fn expand(&self, planner: &mut Planner) -> Result<()> {
        validate_list(&self.connections, "concurrency level")?;
        validate_list(&self.payload_bytes, "multishot payload size")?;

        let address = planner.server(self.port)?;

        ensure!(
            self.requests_per_connection > 0,
            "invalid multishot workload"
        );

        for &connections in &self.connections {
            validate_connections(connections)?;

            for &payload_bytes in &self.payload_bytes {
                validate_uring_size(payload_bytes)?;

                let loadgen = EchoLoad {
                    warmup_ms: planner.warmup_ms,
                    address,
                    connections,
                    requests_per_connection: self.requests_per_connection,
                    payload_bytes,
                    streaming_echo: true,
                    traffic: None,
                };

                let variants = [false, true].map(|is_multi| Workload::MultishotTcp {
                    server: MultiServer {
                        address,
                        work: MultiWork::Tcp,
                        is_multi,
                        payload_bytes,
                    },
                    loadgen,
                });

                planner.group(variants);
            }
        }

        Ok(())
    }
}

#[derive(Debug, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct UdpMulti {
    #[serde(default = "enabled")]
    pub(super) enabled: bool,
    port: u16,
    #[serde(deserialize_with = "sizes")]
    clients: Vec<usize>,
    requests_per_client: u32,
    timeout_ms: u64,
    #[serde(deserialize_with = "sizes")]
    payload_bytes: Vec<usize>,
}

impl UdpMulti {
    pub(super) fn expand(&self, planner: &mut Planner) -> Result<()> {
        validate_list(&self.clients, "concurrency level")?;
        validate_list(&self.payload_bytes, "multishot payload size")?;

        ensure!(self.timeout_ms > 0, "timeout_ms must be positive");
        ensure!(
            self.requests_per_client > 0,
            "requests_per_client must be positive"
        );

        for &clients in &self.clients {
            let (address, peer) = planner.udp_peers(self.port, clients)?;

            for &payload_bytes in &self.payload_bytes {
                ensure!(
                    (8..=65_507).contains(&payload_bytes),
                    "invalid UDP payload size"
                );

                let loadgen = UdpLoad {
                    warmup_ms: planner.warmup_ms,
                    address,
                    local: Some(peer),
                    clients,
                    requests_per_client: self.requests_per_client,
                    payload_bytes,
                    timeout_ms: self.timeout_ms,
                };

                let variants = [false, true].map(|is_multi| Workload::MultishotUdp {
                    server: MultiServer {
                        address,
                        work: MultiWork::Udp { peer, clients },
                        is_multi,
                        payload_bytes,
                    },
                    loadgen,
                });

                planner.group(variants);
            }
        }

        Ok(())
    }
}

#[derive(Debug, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct TcpBuffers {
    #[serde(default = "enabled")]
    pub(super) enabled: bool,
    port: u16,
    #[serde(deserialize_with = "sizes")]
    connections: Vec<usize>,
    requests_per_connection: u32,
    buffer_bytes: usize,
    #[serde(deserialize_with = "sizes")]
    payload_bytes: Vec<usize>,
}

impl TcpBuffers {
    pub(super) fn expand(&self, planner: &mut Planner, modes: [BufferMode; 2]) -> Result<()> {
        validate_list(&self.connections, "concurrency level")?;
        validate_list(&self.payload_bytes, "TCP message size")?;

        let address = planner.server(self.port)?;
        let buffer_bytes = self.buffer_bytes;
        let has_provided = modes.contains(&BufferMode::Provided);

        validate_uring_size(buffer_bytes)?;

        if !has_provided {
            ensure!(buffer_bytes <= 1 << 30, "fixed buffers cannot exceed 1 GiB");
        }

        ensure!(
            self.requests_per_connection > 0,
            "requests_per_connection must be positive"
        );

        for &connections in &self.connections {
            validate_connections(connections)?;

            for &payload_bytes in &self.payload_bytes {
                ensure!(
                    (1..=buffer_bytes).contains(&payload_bytes),
                    "messages must be nonempty and fit in buffer_bytes"
                );

                if has_provided {
                    ensure!(
                        payload_bytes < buffer_bytes,
                        "no room for incremental reads"
                    );
                }

                let loadgen = EchoLoad {
                    warmup_ms: planner.warmup_ms,
                    address,
                    connections,
                    requests_per_connection: self.requests_per_connection,
                    payload_bytes,
                    streaming_echo: false,
                    traffic: None,
                };

                let variants = modes.map(|mode| Workload::TcpBuffer {
                    server: BufferServer {
                        address,
                        connections,
                        buffer_bytes,
                        mode,
                    },
                    loadgen,
                });

                planner.group(variants);
            }
        }

        Ok(())
    }
}
