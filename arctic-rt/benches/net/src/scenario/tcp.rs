use std::net::SocketAddr;

use anyhow::{Result, ensure};
use common::proto::{
    ChurnLoad, EchoLoad, HalfClose, IdleLoad, ProxyProfile, Runtime, TcpServer, Traffic, Upstream,
    Workload,
};
use common::tcp::{PROXY_HALF_CLOSE, payload_bytes, validate_connections};
use serde::Deserialize;

use super::{Planner, enabled, runtimes, sizes, validate_list};

fn payloads() -> Vec<usize> {
    vec![4096, 8192, 16384]
}

fn profiles() -> Vec<ProxyProfile> {
    vec![
        ProxyProfile::SmallPackets,
        ProxyProfile::LargePackets,
        ProxyProfile::FullDuplex,
        ProxyProfile::SlowClient,
        ProxyProfile::SlowUpstream,
        ProxyProfile::HalfClose,
    ]
}

fn slow_read_us() -> u64 {
    1000
}

fn half_close_cycles() -> u32 {
    32
}

fn churn_payload() -> usize {
    64
}

fn validate_levels(connections: &[usize], runtimes: &[Runtime]) -> Result<()> {
    validate_list(connections, "concurrency level")?;
    validate_list(runtimes, "runtime")?;

    for &level in connections {
        validate_connections(level)?;
    }

    Ok(())
}

fn servers(address: SocketAddr, runtimes: &[Runtime]) -> impl Iterator<Item = TcpServer> {
    runtimes.iter().map(move |&runtime| TcpServer {
        address,
        runtime,
        buffer_bytes: 16 * 1024,
        is_abrupt: false,
        upstream: None,
        half_close: None,
    })
}

#[derive(Debug, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct TcpEcho {
    #[serde(default = "enabled")]
    pub(super) enabled: bool,
    port: u16,
    #[serde(deserialize_with = "sizes")]
    connections: Vec<usize>,
    requests_per_connection: u32,
    #[serde(default = "runtimes")]
    runtimes: Vec<Runtime>,
    #[serde(default = "payloads", deserialize_with = "sizes")]
    payload_bytes: Vec<usize>,
}

impl TcpEcho {
    pub(super) fn expand(&self, planner: &mut Planner, is_streaming: bool) -> Result<()> {
        let address = planner.server(self.port)?;
        validate_levels(&self.connections, &self.runtimes)?;
        validate_list(&self.payload_bytes, "payload size")?;

        ensure!(
            self.requests_per_connection > 0,
            "requests_per_connection must be positive"
        );

        for &size in &self.payload_bytes {
            ensure!(size > 0, "payload_bytes must be positive");
        }

        for &connections in &self.connections {
            for &payload_bytes in &self.payload_bytes {
                let loadgen = EchoLoad {
                    warmup_ms: planner.warmup_ms,
                    address,
                    connections,
                    requests_per_connection: self.requests_per_connection,
                    payload_bytes,
                    streaming_echo: is_streaming,
                    traffic: None,
                };

                planner.group(servers(address, &self.runtimes).map(|mut server| {
                    if !is_streaming {
                        server.buffer_bytes = 64 * 1024;
                    }

                    Workload::TcpEcho {
                        server,
                        loadgen,
                        upstream: None,
                    }
                }));
            }
        }

        Ok(())
    }
}

#[derive(Debug, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct TcpProxy {
    #[serde(default = "enabled")]
    pub(super) enabled: bool,
    port: u16,
    upstream_port: u16,
    upstream_threads: Option<usize>,
    #[serde(deserialize_with = "sizes")]
    connections: Vec<usize>,
    requests_per_connection: u32,
    #[serde(default = "runtimes")]
    runtimes: Vec<Runtime>,
    #[serde(default = "profiles")]
    profiles: Vec<ProxyProfile>,
    #[serde(default = "slow_read_us")]
    slow_read_us: u64,
    #[serde(default = "half_close_cycles")]
    half_close_cycles_per_client: u32,
}

impl TcpProxy {
    pub(super) fn expand(&self, planner: &mut Planner) -> Result<()> {
        let address = planner.server(self.port)?;
        let endpoint = planner.upstream(self.upstream_port)?;
        let threads = self.upstream_threads.unwrap_or(planner.loadgen_threads);
        let warmup_ms = planner.warmup_ms;
        validate_levels(&self.connections, &self.runtimes)?;
        validate_list(&self.profiles, "proxy profile")?;

        ensure!(
            address != endpoint,
            "proxy and upstream endpoints must differ"
        );
        ensure!(threads > 0, "upstream_threads must be positive");

        planner.upstream_threads = Some(threads);

        for &connections in &self.connections {
            for &profile in &self.profiles {
                let is_half_close = profile == ProxyProfile::HalfClose;

                let chunks = if is_half_close {
                    self.half_close_cycles_per_client
                } else {
                    self.requests_per_connection
                };

                let traffic = Traffic {
                    warmup_ms,
                    profile,
                    slow_read_us: self.slow_read_us,
                    chunks,
                };

                traffic.validate()?;

                planner.group(servers(address, &self.runtimes).map(|mut server| {
                    server.upstream = Some(endpoint);

                    let upstream = Some(Upstream {
                        address: endpoint,
                        traffic,
                    });

                    // The upstream handles half-close while the proxy only forwards bytes.
                    if is_half_close {
                        let loadgen = ChurnLoad {
                            warmup_ms,
                            address,
                            connections,
                            cycles_per_client: chunks,
                            is_abrupt: false,
                            payload_bytes: PROXY_HALF_CLOSE.request_bytes,
                            response_bytes: Some(PROXY_HALF_CLOSE.response_bytes),
                        };

                        Workload::TcpChurn {
                            server,
                            loadgen,
                            upstream,
                        }
                    } else {
                        let loadgen = EchoLoad {
                            warmup_ms,
                            address,
                            connections,
                            requests_per_connection: chunks,
                            payload_bytes: payload_bytes(profile),
                            streaming_echo: false,
                            traffic: Some(traffic),
                        };

                        Workload::TcpEcho {
                            server,
                            loadgen,
                            upstream,
                        }
                    }
                }));
            }
        }

        Ok(())
    }
}

#[derive(Debug, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct TcpConnectionChurn {
    #[serde(default = "enabled")]
    pub(super) enabled: bool,
    port: u16,
    #[serde(deserialize_with = "sizes")]
    connections: Vec<usize>,
    cycles_per_client: u32,
    #[serde(default = "churn_payload")]
    payload_bytes: usize,
    #[serde(default = "runtimes")]
    runtimes: Vec<Runtime>,
}

impl TcpConnectionChurn {
    pub(super) fn expand(&self, planner: &mut Planner, is_abrupt: bool) -> Result<()> {
        let address = planner.server(self.port)?;
        validate_levels(&self.connections, &self.runtimes)?;

        ensure!(
            self.cycles_per_client > 0,
            "cycles_per_client must be positive"
        );

        ensure!(
            !is_abrupt || self.payload_bytes > 0,
            "tcp_abrupt requires a nonempty echo"
        );

        for &connections in &self.connections {
            let loadgen = ChurnLoad {
                warmup_ms: planner.warmup_ms,
                address,
                connections,
                cycles_per_client: self.cycles_per_client,
                is_abrupt,
                payload_bytes: self.payload_bytes,
                response_bytes: None,
            };

            planner.group(
                servers(address, &self.runtimes).map(|server| Workload::TcpChurn {
                    server: TcpServer {
                        is_abrupt,
                        ..server
                    },
                    loadgen,
                    upstream: None,
                }),
            );
        }

        Ok(())
    }
}

#[derive(Debug, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct TcpHalfClose {
    #[serde(default = "enabled")]
    pub(super) enabled: bool,
    port: u16,
    #[serde(deserialize_with = "sizes")]
    connections: Vec<usize>,
    cycles_per_client: u32,
    request_bytes: usize,
    #[serde(deserialize_with = "sizes")]
    response_bytes: Vec<usize>,
    #[serde(default = "runtimes")]
    runtimes: Vec<Runtime>,
}

impl TcpHalfClose {
    pub(super) fn expand(&self, planner: &mut Planner) -> Result<()> {
        let address = planner.server(self.port)?;
        validate_levels(&self.connections, &self.runtimes)?;
        validate_list(&self.response_bytes, "response size")?;

        ensure!(
            self.cycles_per_client > 0,
            "cycles_per_client must be positive"
        );

        ensure!(self.request_bytes > 0, "request_bytes must be positive");

        for &size in &self.response_bytes {
            ensure!(size > 0, "response_bytes must be positive");
        }

        for &connections in &self.connections {
            for &response_bytes in &self.response_bytes {
                let half_close = Some(HalfClose {
                    request_bytes: self.request_bytes,
                    response_bytes,
                });

                let loadgen = ChurnLoad {
                    warmup_ms: planner.warmup_ms,
                    address,
                    connections,
                    cycles_per_client: self.cycles_per_client,
                    is_abrupt: false,
                    payload_bytes: self.request_bytes,
                    response_bytes: Some(response_bytes),
                };

                planner.group(
                    servers(address, &self.runtimes).map(|server| Workload::TcpChurn {
                        server: TcpServer {
                            half_close,
                            ..server
                        },
                        loadgen,
                        upstream: None,
                    }),
                );
            }
        }

        Ok(())
    }
}

#[derive(Debug, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct TcpIdle {
    #[serde(default = "enabled")]
    pub(super) enabled: bool,
    port: u16,
    #[serde(deserialize_with = "sizes")]
    connections: Vec<usize>,
    idle_ms: u64,
    #[serde(default = "runtimes")]
    runtimes: Vec<Runtime>,
}

impl TcpIdle {
    pub(super) fn expand(&self, planner: &mut Planner) -> Result<()> {
        let address = planner.server(self.port)?;
        let warmup_ms = planner.warmup_ms;
        validate_levels(&self.connections, &self.runtimes)?;

        ensure!(self.idle_ms > 0, "idle_ms must be positive");

        for &connections in &self.connections {
            planner.group(
                servers(address, &self.runtimes).map(|server| Workload::TcpIdle {
                    server,
                    loadgen: IdleLoad {
                        warmup_ms,
                        address,
                        connections,
                    },
                    idle_ms: self.idle_ms,
                }),
            );
        }

        Ok(())
    }
}

////////////////////////////////////////////////////////////////////////////////

#[cfg(test)]
mod tests {
    use std::net::{IpAddr, Ipv4Addr};

    use anyhow::Result;
    use common::proto::Workload;
    use serde_json::{Value, json};
    use test_case::test_case;

    use crate::scenario::{Addresses, DEFAULT_RUNTIMES, Measurement, Scenarios};

    const ADDRESSES: Addresses = Addresses {
        server: IpAddr::V4(Ipv4Addr::LOCALHOST),
        loadgen: None,
        upstream: None,
    };

    fn settings() -> Value {
        json!({"port": 9000, "connections": 2, "requests_per_connection": 10})
    }

    #[test_case("tcp_echo", false, 65536)]
    #[test_case("tcp_streaming", true, 16384)]
    fn defaults(name: &str, is_streaming: bool, buffer: usize) -> Result<()> {
        let scenarios: Scenarios = serde_json::from_value(json!({(name): settings()}))?;

        let measurement = Measurement {
            warmup_ms: 100,
            ..Default::default()
        };

        let schedule = scenarios.plan(ADDRESSES, measurement)?;
        let plans = schedule.plans();
        assert_eq!(plans.len(), 3 * DEFAULT_RUNTIMES.len());

        for (i, plan) in plans.iter().enumerate() {
            let Workload::TcpEcho {
                server,
                loadgen,
                upstream,
            } = &plan.workload
            else {
                anyhow::bail!("expected TCP echo");
            };

            assert_eq!(plan.run, 0);
            assert_eq!(plan.scenario, name);
            assert_eq!(plan.loadgen_threads, 4);
            assert_eq!(server.runtime, DEFAULT_RUNTIMES[i % DEFAULT_RUNTIMES.len()]);
            assert_eq!(server.buffer_bytes, buffer);
            assert_eq!(server.address, loadgen.address);
            assert_eq!(loadgen.connections, 2);
            assert_eq!(loadgen.payload_bytes, 4096 << (i / DEFAULT_RUNTIMES.len()));
            assert_eq!(loadgen.warmup_ms, 100);
            assert_eq!(loadgen.streaming_echo, is_streaming);
            assert!(upstream.is_none());
        }

        Ok(())
    }

    #[test_case("tcp_echo")]
    #[test_case("tcp_streaming")]
    fn large_connection_levels(name: &str) -> Result<()> {
        let mut spec = settings();
        spec["connections"] = json!([2048, 4096, 65535]);
        spec["requests_per_connection"] = json!(1000);
        let scenarios: Scenarios = serde_json::from_value(json!({(name): spec}))?;
        let schedule = scenarios.plan(ADDRESSES, Measurement::default())?;
        let variants = 3 * DEFAULT_RUNTIMES.len();
        assert_eq!(schedule.plans().len(), 3 * variants);

        let groups = schedule.plans().chunks_exact(variants);

        for (group, expected) in groups.zip([2048, 4096, 65535]) {
            for plan in group {
                let Workload::TcpEcho { loadgen, .. } = &plan.workload else {
                    anyhow::bail!("expected TCP echo");
                };

                assert_eq!(loadgen.connections, expected);
            }
        }

        Ok(())
    }

    #[test_case("connections", json!([8, 0]))]
    #[test_case("connections", json!([8, 65536]))]
    #[test_case("connections", json!([]))]
    #[test_case("connections", json!([1, 1]))]
    #[test_case("port", json!(0))]
    #[test_case("requests_per_connection", json!(0))]
    #[test_case("payload_bytes", json!([1, 0]))]
    #[test_case("runtimes", json!(["smol", "smol"]))]
    fn rejects_invalid_settings(field: &str, value: Value) -> Result<()> {
        let mut spec = settings();
        spec[field] = value;
        let scenarios: Scenarios = serde_json::from_value(json!({"tcp_echo": spec}))?;
        assert!(scenarios.plan(ADDRESSES, Measurement::default()).is_err());
        Ok(())
    }
}
