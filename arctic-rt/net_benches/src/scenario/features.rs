use anyhow::{Result, ensure};
use net_benches::{
    BufferMode, BufferServer, EchoLoad, MultiServer, MultiWork, Runtime, SendLoad, SendMode,
    UdpLoad, client_address,
};
use serde::{Deserialize, Serialize};
use serde_json::json;

use super::{Config, Feature, Plan, Role, Scenario, Worker, enabled, sizes, validate_list};

#[derive(Debug, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct SendZc {
    #[serde(default = "enabled")]
    pub(super) enabled: bool,
    port: u16,
    #[serde(deserialize_with = "sizes")]
    pub(super) connections: Vec<usize>,
    bytes_per_connection: usize,
    #[serde(deserialize_with = "sizes")]
    payload_bytes: Vec<usize>,
}

#[derive(Debug, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct TcpMulti {
    #[serde(default = "enabled")]
    pub(super) enabled: bool,
    port: u16,
    #[serde(deserialize_with = "sizes")]
    pub(super) connections: Vec<usize>,
    requests_per_connection: u32,
    #[serde(deserialize_with = "sizes")]
    payload_bytes: Vec<usize>,
}

#[derive(Debug, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct UdpMulti {
    #[serde(default = "enabled")]
    pub(super) enabled: bool,
    port: u16,
    #[serde(deserialize_with = "sizes")]
    pub(super) clients: Vec<usize>,
    requests_per_client: u32,
    timeout_ms: u64,
    #[serde(deserialize_with = "sizes")]
    payload_bytes: Vec<usize>,
}

#[derive(Debug, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct TcpBuffers {
    #[serde(default = "enabled")]
    pub(super) enabled: bool,
    port: u16,
    #[serde(deserialize_with = "sizes")]
    pub(super) connections: Vec<usize>,
    requests_per_connection: u32,
    pub buffer_bytes: usize,
    #[serde(deserialize_with = "sizes")]
    payload_bytes: Vec<usize>,
}

impl Config {
    pub(super) fn expand_send<'a>(
        &'a self,
        run: usize,
        spec: &SendZc,
        connections: usize,
        plans: &mut Vec<Plan<'a>>,
    ) -> Result<()> {
        let address = self.machines.server.endpoint(spec.port, Role::Server)?;

        ensure!(
            (1..=256).contains(&connections),
            "send_zc connections must be 1..=256"
        );

        validate_list(&spec.payload_bytes, "send_zc payload size")?;
        let bytes = spec.bytes_per_connection;

        ensure!(
            bytes > 0 && bytes.checked_mul(connections).is_some(),
            "invalid send_zc byte count"
        );

        for &payload_bytes in &spec.payload_bytes {
            ensure!(
                (1..=1048576).contains(&payload_bytes),
                "send_zc payload_bytes must be 1..=1048576"
            );

            ensure!(
                bytes.is_multiple_of(payload_bytes),
                "bytes_per_connection must be a multiple of each send size"
            );

            for mode in [SendMode::Send, SendMode::SendZc] {
                let params = json!(SendLoad {
                    warmup_ms: self.warmup_ms(),
                    address,
                    connections,
                    bytes_per_connection: bytes,
                    payload_bytes,
                    mode,
                });

                plans.push(Plan {
                    run,
                    runtime: Runtime::Arctic,
                    concurrency: connections,
                    rate_pps: 0,
                    feature: Some(Feature::Send(mode)),
                    payload_bytes,
                    profile: None,
                    half_close: None,
                    idle_ms: None,
                    services: vec![Worker {
                        role: Role::Server,
                        machine: &self.machines.server,
                        binary: "tcp-send-server",
                        params: params.clone(),
                    }],
                    driver: Worker {
                        role: Role::Loadgen,
                        machine: &self.machines.loadgen,
                        binary: "tcp-send-loadgen",
                        params,
                    },
                });
            }
        }

        Ok(())
    }

    pub(super) fn expand_buffers<'a>(
        &'a self,
        run: usize,
        spec: &TcpBuffers,
        connections: usize,
        modes: [BufferMode; 2],
        plans: &mut Vec<Plan<'a>>,
    ) -> Result<()> {
        let address = self.machines.server.endpoint(spec.port, Role::Server)?;
        let buffer_bytes = spec.buffer_bytes;

        ensure!(
            (1..=64).contains(&connections),
            "buffer comparison needs 1..=64 connections"
        );

        ensure!(
            (2..=1048576).contains(&buffer_bytes),
            "buffer_bytes must be 2..=1048576"
        );

        ensure!(
            spec.requests_per_connection >= 2,
            "at least two requests per connection required"
        );

        validate_list(&spec.payload_bytes, "TCP message size")?;

        for &payload_bytes in &spec.payload_bytes {
            ensure!(
                (1..=buffer_bytes).contains(&payload_bytes),
                "messages must be nonempty and fit in buffer_bytes"
            );

            if modes.contains(&BufferMode::Provided) {
                ensure!(
                    payload_bytes < buffer_bytes,
                    "no room for incremental reads"
                );
            }

            let load = EchoLoad {
                warmup_ms: self.warmup_ms(),
                address,
                connections,
                payload_bytes,
                requests_per_connection: spec.requests_per_connection,
                streaming_echo: false,
                traffic: None,
            };

            for mode in modes {
                let server = BufferServer {
                    address,
                    connections,
                    buffer_bytes,
                    mode,
                };

                plans.push(Plan {
                    run,
                    runtime: Runtime::Arctic,
                    concurrency: connections,
                    rate_pps: 0,
                    feature: Some(Feature::Buffer(mode)),
                    payload_bytes,
                    profile: None,
                    half_close: None,
                    idle_ms: None,
                    services: vec![Worker {
                        role: Role::Server,
                        machine: &self.machines.server,
                        binary: "tcp-buffer-server",
                        params: json!(server),
                    }],
                    driver: Worker {
                        role: Role::Loadgen,
                        machine: &self.machines.loadgen,
                        binary: "tcp-echo-loadgen",
                        params: json!(load),
                    },
                });
            }
        }

        Ok(())
    }

    pub(super) fn expand_multi<'a>(
        &'a self,
        run: usize,
        scenario: &Scenario,
        clients: usize,
        plans: &mut Vec<Plan<'a>>,
    ) -> Result<()> {
        let (port, iterations, sizes, work) = match scenario {
            Scenario::TcpMulti(s) => (
                s.port,
                s.requests_per_connection,
                s.payload_bytes.as_slice(),
                MultiWork::Tcp,
            ),
            Scenario::UdpMulti(s) => {
                ensure!((1..=60000).contains(&s.timeout_ms), "invalid UDP timeout");
                let peer = self.machines.loadgen.endpoint(s.port, Role::Loadgen)?;
                let work = MultiWork::Udp { peer, clients };

                (
                    s.port,
                    s.requests_per_client,
                    s.payload_bytes.as_slice(),
                    work,
                )
            }
            _ => anyhow::bail!("expected multishot comparison"),
        };

        ensure!(
            (1..=1024).contains(&clients) && iterations > 0,
            "invalid multishot workload"
        );

        let address = self.machines.server.endpoint(port, Role::Server)?;
        validate_list(sizes, "multishot payload size")?;

        for &payload_bytes in sizes {
            for is_multi in [false, true] {
                let (binary, params) = match work {
                    MultiWork::Tcp => {
                        ensure!(
                            (1..=1048576).contains(&payload_bytes),
                            "invalid TCP chunk size"
                        );

                        (
                            "tcp-echo-loadgen",
                            json!(EchoLoad {
                                warmup_ms: self.warmup_ms(),
                                address,
                                connections: clients,
                                requests_per_connection: iterations,
                                payload_bytes,
                                streaming_echo: true,
                                traffic: None,
                            }),
                        )
                    }
                    MultiWork::Udp { peer, .. } => {
                        ensure!(
                            (8..=65507).contains(&payload_bytes),
                            "invalid UDP payload size"
                        );

                        ensure!(
                            address != peer && address.is_ipv4() == peer.is_ipv4(),
                            "invalid UDP peers"
                        );

                        client_address(address, clients - 1)?;

                        let Scenario::UdpMulti(spec) = scenario else {
                            anyhow::bail!("missing UDP settings")
                        };

                        (
                            "udp-echo-loadgen",
                            json!(UdpLoad {
                                warmup_ms: self.warmup_ms(),
                                address,
                                local: Some(peer),
                                clients,
                                requests_per_client: iterations,
                                timeout_ms: spec.timeout_ms,
                                payload_bytes,
                            }),
                        )
                    }
                };

                let feature = if is_multi {
                    Feature::RecvMulti
                } else {
                    Feature::Recv
                };

                let server = MultiServer {
                    address,
                    work,
                    is_multi,
                    payload_bytes,
                };

                plans.push(Plan {
                    run,
                    runtime: Runtime::Arctic,
                    concurrency: clients,
                    rate_pps: 0,
                    feature: Some(feature),
                    payload_bytes,
                    profile: None,
                    half_close: None,
                    idle_ms: None,
                    services: vec![Worker {
                        role: Role::Server,
                        machine: &self.machines.server,
                        binary: "multishot-server",
                        params: json!(server),
                    }],
                    driver: Worker {
                        role: Role::Loadgen,
                        machine: &self.machines.loadgen,
                        binary,
                        params,
                    },
                });
            }
        }

        Ok(())
    }
}
