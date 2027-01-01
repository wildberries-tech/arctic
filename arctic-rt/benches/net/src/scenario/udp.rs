use anyhow::{Context, Result, ensure};
use common::proto::{Burst, Runtime, UdpFlow, UdpFlowServer, UdpLoad, UdpServer, Workload};
use common::udp::{validate, validate_clients};
use serde::Deserialize;

use super::{Planner, enabled, runtimes, sizes, validate_list};

#[derive(Debug, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct UdpEcho {
    #[serde(default = "enabled")]
    pub(super) enabled: bool,
    port: u16,
    #[serde(deserialize_with = "sizes")]
    clients: Vec<usize>,
    requests_per_client: u32,
    timeout_ms: u64,
    #[serde(deserialize_with = "sizes")]
    payload_bytes: Vec<usize>,
    #[serde(default = "runtimes")]
    runtimes: Vec<Runtime>,
}

impl UdpEcho {
    pub(super) fn expand(&self, planner: &mut Planner) -> Result<()> {
        validate_list(&self.clients, "concurrency level")?;
        let address = planner.server(self.port)?;
        validate_list(&self.runtimes, "runtime")?;
        validate_list(&self.payload_bytes, "UDP payload size")?;

        ensure!(
            self.requests_per_client > 0,
            "requests_per_client must be positive"
        );

        ensure!(self.timeout_ms > 0, "timeout_ms must be positive");

        for &clients in &self.clients {
            validate_clients(clients)?;

            for &payload_bytes in &self.payload_bytes {
                ensure!(
                    (8..=65507).contains(&payload_bytes),
                    "UDP payload_bytes must be 8..=65507"
                );

                let loadgen = UdpLoad {
                    warmup_ms: planner.warmup_ms,
                    address,
                    local: None,
                    clients,
                    requests_per_client: self.requests_per_client,
                    timeout_ms: self.timeout_ms,
                    payload_bytes,
                };

                let variants = self.runtimes.iter().map(|&runtime| Workload::UdpEcho {
                    server: UdpServer {
                        address,
                        runtime,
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

#[derive(Debug)]
pub(super) enum Direction {
    Send,
    Receive,
    Burst,
}

#[derive(Debug, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct UdpStream {
    #[serde(default = "enabled")]
    pub(super) enabled: bool,
    port: u16,
    #[serde(default = "default_streams", deserialize_with = "sizes")]
    streams: Vec<usize>,
    #[serde(default = "default_rates", deserialize_with = "sizes")]
    rates_pps: Vec<usize>,
    datagrams: u32,
    drain_ms: u64,
    burst_size: Option<u32>,
    gap_us: Option<u64>,
    #[serde(deserialize_with = "sizes")]
    payload_bytes: Vec<usize>,
    #[serde(default = "runtimes")]
    runtimes: Vec<Runtime>,
}

fn default_streams() -> Vec<usize> {
    vec![1]
}

fn default_rates() -> Vec<usize> {
    vec![0]
}

impl UdpStream {
    pub(super) fn expand(&self, planner: &mut Planner, direction: Direction) -> Result<()> {
        validate_list(&self.streams, "concurrency level")?;
        let is_sender = matches!(direction, Direction::Send);

        let burst = if matches!(direction, Direction::Burst) {
            Some(Burst {
                size: self.burst_size.context("udp_burst requires burst_size")?,
                gap_us: self.gap_us.context("udp_burst requires gap_us")?,
            })
        } else {
            ensure!(
                self.burst_size.is_none() && self.gap_us.is_none(),
                "burst_size and gap_us are only valid for udp_burst"
            );

            None
        };

        validate_list(&self.rates_pps, "rates_pps")?;

        validate_list(&self.runtimes, "runtime")?;
        validate_list(&self.payload_bytes, "UDP payload size")?;

        for &streams in &self.streams {
            let (server, loadgen) = planner.udp_peers(self.port, streams)?;

            for &payload_bytes in &self.payload_bytes {
                for &rate_pps in &self.rates_pps {
                    let flow = UdpFlow {
                        streams,
                        rate_pps,
                        warmup_ms: planner.warmup_ms,
                        local: server,
                        peer: loadgen,
                        is_sender,
                        burst,
                        datagrams: self.datagrams,
                        payload_bytes,
                        tag: 0,
                    };

                    validate(flow)?;

                    let variants = self.runtimes.iter().map(|&runtime| Workload::UdpFlow {
                        server: UdpFlowServer { runtime, flow },
                        loadgen: UdpFlow {
                            local: loadgen,
                            peer: server,
                            is_sender: !is_sender,
                            ..flow
                        },
                        drain_ms: self.drain_ms,
                    });

                    planner.group(variants);
                }
            }
        }

        Ok(())
    }
}
