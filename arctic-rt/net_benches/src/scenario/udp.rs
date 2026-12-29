use std::hash::{BuildHasher, RandomState};

use anyhow::{Context, Result, ensure};
use net_benches::{Burst, Runtime, UdpFlow, UdpFlowServer, UdpLoad, UdpServer};
use serde::{Deserialize, Serialize};
use serde_json::json;

use super::{Config, Plan, Role, Scenario, Worker, enabled, runtimes, sizes, validate_list};

#[derive(Debug, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct UdpEcho {
    #[serde(default = "enabled")]
    pub(super) enabled: bool,
    port: u16,
    #[serde(deserialize_with = "sizes")]
    pub(super) clients: Vec<usize>,
    requests_per_client: u32,
    timeout_ms: u64,
    #[serde(deserialize_with = "sizes")]
    payload_bytes: Vec<usize>,
    #[serde(default = "runtimes")]
    runtimes: Vec<Runtime>,
}

#[derive(Debug, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct UdpStream {
    #[serde(default = "enabled")]
    pub(super) enabled: bool,
    port: u16,
    pub datagrams: u32,
    pub drain_ms: u64,
    #[serde(skip_serializing_if = "Option::is_none")]
    burst_size: Option<u32>,
    #[serde(skip_serializing_if = "Option::is_none")]
    gap_us: Option<u64>,
    #[serde(deserialize_with = "sizes")]
    payload_bytes: Vec<usize>,
    #[serde(default = "runtimes")]
    runtimes: Vec<Runtime>,
}

impl UdpStream {
    pub fn bursts(&self) -> Option<u32> {
        self.datagrams.checked_div(self.burst_size?)
    }
}

impl Plan<'_> {
    // Delayed datagrams from an earlier repetition must not count as fresh deliveries.
    pub fn advance_udp_tag(&mut self) -> Result<()> {
        let previous: u32 = serde_json::from_value(self.driver.params["tag"].clone())?;
        let tag = previous.wrapping_add(1);
        self.driver.params["tag"] = tag.into();

        for service in &mut self.services {
            service.params["tag"] = tag.into();
        }

        Ok(())
    }
}

impl Config {
    pub(super) fn expand_flow<'a>(
        &'a self,
        run: usize,
        spec: &UdpStream,
        scenario: &Scenario,
        plans: &mut Vec<Plan<'a>>,
    ) -> Result<()> {
        let is_send = matches!(scenario, Scenario::UdpSend(_));

        let burst = if matches!(scenario, Scenario::UdpBurst(_)) {
            let burst = Burst {
                size: spec.burst_size.context("udp_burst requires burst_size")?,
                gap_us: spec.gap_us.context("udp_burst requires gap_us")?,
            };

            burst.count(spec.datagrams)?;
            Some(burst)
        } else {
            ensure!(
                spec.burst_size.is_none() && spec.gap_us.is_none(),
                "burst_size and gap_us are only valid for udp_burst"
            );

            None
        };

        let server = self.machines.server.endpoint(spec.port, Role::Server)?;
        let loadgen = self.machines.loadgen.endpoint(spec.port, Role::Loadgen)?;
        ensure!(server != loadgen, "UDP endpoints must be distinct");

        ensure!(
            server.is_ipv4() == loadgen.is_ipv4(),
            "UDP address families must match"
        );

        ensure!(
            (1..=100_000_000).contains(&spec.datagrams),
            "datagrams must be 1..=100000000"
        );

        ensure!(
            (1..=60000).contains(&spec.drain_ms),
            "drain_ms must be 1..=60000"
        );

        validate_list(&spec.runtimes, "runtime")?;
        validate_list(&spec.payload_bytes, "UDP payload size")?;
        let tags = RandomState::new();

        for &payload_bytes in &spec.payload_bytes {
            ensure!(
                (8..=65507).contains(&payload_bytes),
                "UDP payload_bytes must be 8..=65507"
            );

            for &runtime in &spec.runtimes {
                let flow = UdpFlow {
                    warmup_ms: self.warmup_ms(),
                    local: server,
                    peer: loadgen,
                    is_sender: is_send,
                    burst,
                    datagrams: spec.datagrams,
                    payload_bytes,
                    tag: tags.hash_one(plans.len()) as u32,
                };

                let server_worker = Worker {
                    role: Role::Server,
                    machine: &self.machines.server,
                    binary: "udp-flow-server",
                    params: json!(UdpFlowServer { runtime, flow }),
                };

                let client = Worker {
                    role: Role::Loadgen,
                    machine: &self.machines.loadgen,
                    binary: "udp-flow-loadgen",
                    params: json!(UdpFlow {
                        local: loadgen,
                        peer: server,
                        is_sender: !is_send,
                        ..flow
                    }),
                };

                let (driver, receiver) = if is_send {
                    (server_worker, client)
                } else {
                    (client, server_worker)
                };

                plans.push(Plan {
                    concurrency: 1,
                    feature: None,
                    run,
                    runtime,
                    payload_bytes,
                    profile: None,
                    half_close: None,
                    idle_ms: None,
                    services: vec![receiver],
                    driver,
                });
            }
        }

        Ok(())
    }

    pub(super) fn expand_udp<'a>(
        &'a self,
        run: usize,
        spec: &UdpEcho,
        clients: usize,
        plans: &mut Vec<Plan<'a>>,
    ) -> Result<()> {
        let server = &self.machines.server;
        let address = server.endpoint(spec.port, Role::Server)?;
        validate_list(&spec.runtimes, "runtime")?;
        validate_list(&spec.payload_bytes, "UDP payload size")?;

        ensure!((1..=1024).contains(&clients), "clients must be 1..=1024");

        ensure!(
            spec.requests_per_client > 0,
            "requests_per_client must be positive"
        );

        ensure!(
            (1..=60000).contains(&spec.timeout_ms),
            "timeout_ms must be 1..=60000"
        );

        for &payload_bytes in &spec.payload_bytes {
            ensure!(
                (8..=65507).contains(&payload_bytes),
                "UDP payload_bytes must be 8..=65507"
            );

            let load = UdpLoad {
                warmup_ms: self.warmup_ms(),
                address,
                local: None,
                clients,
                requests_per_client: spec.requests_per_client,
                timeout_ms: spec.timeout_ms,
                payload_bytes,
            };

            for &runtime in &spec.runtimes {
                let service = UdpServer {
                    address,
                    runtime,
                    payload_bytes,
                };

                plans.push(Plan {
                    concurrency: clients,
                    feature: None,
                    run,
                    runtime,
                    payload_bytes,
                    profile: None,
                    half_close: None,
                    idle_ms: None,
                    services: vec![Worker {
                        role: Role::Server,
                        machine: server,
                        binary: "udp-echo-server",
                        params: json!(service),
                    }],
                    driver: Worker {
                        role: Role::Loadgen,
                        machine: &self.machines.loadgen,
                        binary: "udp-echo-loadgen",
                        params: json!(load),
                    },
                });
            }
        }

        Ok(())
    }
}
