use std::ops::Deref;

use common::proto::{BufferMode, Plan, ProxyProfile, Runtime, SendMode, Workload};
use common::tcp::is_streaming;
use serde_json::{Value, json};

use super::Series;
use super::stats::Aggregate;

#[derive(Debug)]
pub(super) struct Variant<'a> {
    pub plan: &'a Plan,
    pub row: Aggregate<'a>,
    pub number: usize,
    pub group: usize,
    details: Details,
}

#[derive(Debug)]
pub(super) struct Details {
    pub name: &'static str,
    pub feature: Option<&'static str>,
    pub runtime: Runtime,
    pub settings: Value,
    pub payload_bytes: usize,
    pub concurrency: usize,
    pub profile: Option<ProxyProfile>,
    pub response_bytes: Option<usize>,
    pub idle_ms: Option<u64>,
    pub is_streaming: bool,
    pub flow: Option<&'static str>,
    pub rate_pps: usize,
    pub bursts: Option<u32>,
}

impl<'a> Variant<'a> {
    pub fn new(series: &'a Series<'_>, number: usize, group: usize, repetitions: usize) -> Self {
        Self {
            plan: series.plan,
            row: Aggregate::new(&series.measurements, repetitions),
            number,
            group,
            details: Details::new(series.plan),
        }
    }
}

impl Deref for Variant<'_> {
    type Target = Details;

    fn deref(&self) -> &Details {
        &self.details
    }
}

impl Details {
    pub fn new(plan: &Plan) -> Self {
        let mut feature = None;
        let mut profile = None;
        let mut response_bytes = None;
        let mut idle_ms = None;
        let mut streaming = false;
        let mut flow = None;
        let mut rate_pps = 0;
        let mut bursts = None;

        let (name, runtime, settings, payload_bytes, concurrency) = match &plan.workload {
            Workload::TcpEcho {
                server, loadgen, ..
            } => {
                let mut settings = json!(loadgen);

                let name = if let Some(traffic) = loadgen.traffic {
                    settings["slow_read_us"] = json!(traffic.slow_read_us);
                    profile = Some(traffic.profile);
                    "TCP proxy"
                } else if loadgen.streaming_echo {
                    "TCP streaming"
                } else {
                    "TCP echo"
                };

                streaming = loadgen.streaming_echo || profile.is_some_and(is_streaming);

                (
                    name,
                    server.runtime,
                    settings,
                    loadgen.payload_bytes,
                    loadgen.connections,
                )
            }
            Workload::TcpChurn {
                server,
                loadgen,
                upstream,
            } => {
                response_bytes = loadgen.response_bytes;

                let name = if let Some(upstream) = upstream {
                    profile = Some(upstream.traffic.profile);
                    "TCP proxy"
                } else if response_bytes.is_some() {
                    "TCP half-close"
                } else if loadgen.is_abrupt {
                    "TCP abrupt connections"
                } else {
                    "TCP connection churn"
                };

                (
                    name,
                    server.runtime,
                    json!(loadgen),
                    loadgen.payload_bytes,
                    loadgen.connections,
                )
            }
            Workload::TcpIdle {
                server,
                loadgen,
                idle_ms: duration,
            } => {
                idle_ms = Some(*duration);

                (
                    "TCP idle",
                    server.runtime,
                    json!(loadgen),
                    0,
                    loadgen.connections,
                )
            }
            Workload::TcpSend(loadgen) => {
                feature = Some(match loadgen.mode {
                    SendMode::Send => "send",
                    SendMode::SendZc => "send_zc",
                });

                (
                    "TCP send vs send_zc",
                    Runtime::Arctic,
                    json!(loadgen),
                    loadgen.payload_bytes,
                    loadgen.connections,
                )
            }
            Workload::TcpBuffer { server, loadgen } => {
                let mut settings = json!(loadgen);
                settings["buffer_bytes"] = json!(server.buffer_bytes);

                feature = Some(match server.mode {
                    BufferMode::Plain | BufferMode::PlainReadWrite => "plain",
                    BufferMode::Provided => "provided",
                    BufferMode::Fixed => "fixed",
                });

                let name = match server.mode {
                    BufferMode::Fixed | BufferMode::PlainReadWrite => "TCP fixed buffers",
                    _ => "TCP receive buffers",
                };

                (
                    name,
                    Runtime::Arctic,
                    settings,
                    loadgen.payload_bytes,
                    loadgen.connections,
                )
            }
            Workload::UdpEcho { server, loadgen } => (
                "UDP echo",
                server.runtime,
                json!(loadgen),
                loadgen.payload_bytes,
                loadgen.clients,
            ),
            Workload::UdpFlow {
                server,
                loadgen,
                drain_ms,
            } => {
                let mut settings = json!(loadgen);
                settings["drain_ms"] = json!(drain_ms);
                rate_pps = loadgen.rate_pps;

                flow = Some(if server.flow.is_sender {
                    "server → loadgen"
                } else {
                    "loadgen → server"
                });

                let name = if let Some(burst) = loadgen.burst {
                    bursts = loadgen.datagrams.checked_div(burst.size);
                    settings["burst_size"] = json!(burst.size);
                    settings["gap_us"] = json!(burst.gap_us);
                    "UDP burst"
                } else if server.flow.is_sender {
                    "UDP send"
                } else {
                    "UDP receive"
                };

                (
                    name,
                    server.runtime,
                    settings,
                    loadgen.payload_bytes,
                    loadgen.streams,
                )
            }
            Workload::MultishotTcp { server, loadgen } => {
                feature = Some(if server.is_multi {
                    "recv_multi"
                } else {
                    "recv"
                });

                streaming = true;

                (
                    "TCP recv + send vs recv_multi + send",
                    Runtime::Arctic,
                    json!(loadgen),
                    loadgen.payload_bytes,
                    loadgen.connections,
                )
            }
            Workload::MultishotUdp { server, loadgen } => {
                feature = Some(if server.is_multi {
                    "recv_multi"
                } else {
                    "recv"
                });

                (
                    "UDP recv + send vs recv_multi + send",
                    Runtime::Arctic,
                    json!(loadgen),
                    loadgen.payload_bytes,
                    loadgen.clients,
                )
            }
        };

        Self {
            name,
            feature,
            runtime,
            settings,
            payload_bytes,
            concurrency,
            profile,
            response_bytes,
            idle_ms,
            is_streaming: streaming,
            flow,
            rate_pps,
            bursts,
        }
    }
}
