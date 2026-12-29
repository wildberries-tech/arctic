use anyhow::{Context, Result, ensure};
use net_benches::{
    ChurnLoad, EchoLoad, HalfClose, IdleLoad, ProxyProfile, Runtime, TcpServer, Traffic, Upstream,
    validate_worker_threads,
};
use serde::{Deserialize, Serialize};
use serde_json::json;

use super::{
    Config, Machine, Plan, Role, Scenario, Worker, enabled, runtimes, sizes, validate_list,
};

fn payloads() -> Vec<usize> {
    vec![4096, 8192, 16384]
}

fn profiles() -> Vec<ProxyProfile> {
    ProxyProfile::ALL.to_vec()
}

fn slow_read_us() -> u64 {
    1000
}

#[derive(Debug, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct TcpEcho {
    #[serde(default = "enabled")]
    pub(super) enabled: bool,
    port: u16,
    #[serde(deserialize_with = "sizes")]
    pub(super) connections: Vec<usize>,
    requests_per_connection: u32,
    #[serde(default = "runtimes")]
    runtimes: Vec<Runtime>,
    #[serde(default = "payloads", deserialize_with = "sizes")]
    payload_bytes: Vec<usize>,
}

#[derive(Debug, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct TcpProxy {
    #[serde(default = "enabled")]
    pub(super) enabled: bool,
    port: u16,
    upstream_port: u16,
    upstream_threads: Option<usize>,
    #[serde(deserialize_with = "sizes")]
    pub(super) connections: Vec<usize>,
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

fn half_close_cycles() -> u32 {
    32
}

#[derive(Debug, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct TcpHalfClose {
    #[serde(default = "enabled")]
    pub(super) enabled: bool,
    port: u16,
    #[serde(deserialize_with = "sizes")]
    pub(super) connections: Vec<usize>,
    cycles_per_client: u32,
    request_bytes: usize,
    #[serde(deserialize_with = "sizes")]
    response_bytes: Vec<usize>,
    #[serde(default = "runtimes")]
    runtimes: Vec<Runtime>,
}

fn churn_payload() -> usize {
    64
}

#[derive(Debug, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct TcpConnectionChurn {
    #[serde(default = "enabled")]
    pub(super) enabled: bool,
    port: u16,
    #[serde(deserialize_with = "sizes")]
    pub(super) connections: Vec<usize>,
    cycles_per_client: u32,
    #[serde(default = "churn_payload")]
    payload_bytes: usize,
    #[serde(default = "runtimes")]
    runtimes: Vec<Runtime>,
}

#[derive(Debug, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct TcpIdle {
    #[serde(default = "enabled")]
    pub(super) enabled: bool,
    port: u16,
    #[serde(deserialize_with = "sizes")]
    pub(super) connections: Vec<usize>,
    idle_ms: u64,
    #[serde(default = "runtimes")]
    runtimes: Vec<Runtime>,
}

impl Config {
    pub(super) fn expand_tcp<'a>(
        &'a self,
        run: usize,
        scenario: &Scenario,
        connections: usize,
        plans: &mut Vec<Plan<'a>>,
    ) -> Result<()> {
        let (port, iterations, runtimes) = match scenario {
            Scenario::Echo(s) | Scenario::Streaming(s) => {
                (s.port, s.requests_per_connection, &s.runtimes)
            }
            Scenario::Proxy(s) => (s.port, s.requests_per_connection, &s.runtimes),
            Scenario::Idle(s) => (s.port, 1, &s.runtimes),
            Scenario::HalfClose(s) => (s.port, s.cycles_per_client, &s.runtimes),
            Scenario::ConnectionChurn(s) | Scenario::Abrupt(s) => {
                (s.port, s.cycles_per_client, &s.runtimes)
            }
            _ => anyhow::bail!("unexpected scenario in TCP runtime planner"),
        };

        let server = &self.machines.server;
        let address = server.endpoint(port, Role::Server)?;
        validate_list(runtimes, "runtime")?;

        let idle_ms = match scenario {
            Scenario::Idle(s) => {
                ensure!(
                    (1..=65535).contains(&connections),
                    "idle connections must be 1..=65535"
                );

                ensure!(
                    (1..=86400000).contains(&s.idle_ms),
                    "idle_ms must be 1..=86400000"
                );

                Some(s.idle_ms)
            }
            _ => {
                ensure!(
                    (1..=1024).contains(&connections),
                    "connections must be 1..=1024"
                );

                None
            }
        };

        let is_abrupt = matches!(scenario, Scenario::Abrupt(_));
        let is_churn = is_abrupt || matches!(scenario, Scenario::ConnectionChurn(_));

        if is_churn || matches!(scenario, Scenario::HalfClose(_)) {
            ensure!(iterations > 0, "cycles_per_client must be positive");
        } else {
            ensure!(iterations > 0, "requests_per_connection must be positive");
        }

        let mut add =
            |size, backend: Option<(&'a Machine, Upstream)>, half_close: Option<HalfClose>| {
                for &runtime in runtimes {
                    let mut services = Vec::new();
                    let mut upstream = None;
                    let mut traffic = None;

                    if let Some((machine, params)) = &backend {
                        upstream = Some(params.address);
                        traffic = Some(params.traffic);

                        services.push(Worker {
                            role: Role::Upstream,
                            machine,
                            binary: "tcp-upstream",
                            params: json!(params),
                        });
                    }

                    services.push(Worker {
                        role: Role::Server,
                        machine: server,
                        binary: "tcp-echo-server",
                        params: json!(TcpServer {
                            address,
                            runtime,
                            is_abrupt,
                            upstream,
                            half_close: half_close.filter(|_| upstream.is_none()),
                        }),
                    });

                    let (binary, params) = if idle_ms.is_some() {
                        (
                            "tcp-idle-loadgen",
                            json!(IdleLoad {
                                warmup_ms: self.warmup_ms(),
                                address,
                                connections
                            }),
                        )
                    } else if half_close.is_some() || is_churn {
                        let cycles_per_client = match scenario {
                            Scenario::Proxy(proxy) => proxy.half_close_cycles_per_client,
                            _ => iterations,
                        };

                        let load = ChurnLoad {
                            warmup_ms: self.warmup_ms(),
                            address,
                            connections,
                            payload_bytes: size,
                            cycles_per_client,
                            is_abrupt,
                            response_bytes: half_close.map(|spec| spec.response_bytes),
                        };

                        ("tcp-churn-loadgen", json!(load))
                    } else {
                        let load = EchoLoad {
                            warmup_ms: self.warmup_ms(),
                            address,
                            connections,
                            payload_bytes: size,
                            requests_per_connection: iterations,
                            streaming_echo: matches!(scenario, Scenario::Streaming(_)),
                            traffic,
                        };

                        ("tcp-echo-loadgen", json!(load))
                    };

                    plans.push(Plan {
                        concurrency: connections,
                        rate_pps: 0,
                        feature: None,
                        run,
                        runtime,
                        payload_bytes: size,
                        profile: traffic.map(|t| t.profile),
                        half_close,
                        idle_ms,
                        services,
                        driver: Worker {
                            role: Role::Loadgen,
                            machine: &self.machines.loadgen,
                            binary,
                            params,
                        },
                    });
                }
            };

        match scenario {
            Scenario::Echo(echo) | Scenario::Streaming(echo) => {
                validate_list(&echo.payload_bytes, "payload size")?;

                for &size in &echo.payload_bytes {
                    ensure!(
                        (1..=1048576).contains(&size),
                        "payload_bytes must be 1..=1048576"
                    );
                    add(size, None, None);
                }
            }
            Scenario::Idle(_) => add(0, None, None),
            Scenario::ConnectionChurn(churn) | Scenario::Abrupt(churn) => {
                ensure!(
                    !is_abrupt || churn.payload_bytes > 0,
                    "tcp_abrupt requires a nonempty echo"
                );

                ensure!(
                    churn.payload_bytes <= 1048576,
                    "payload_bytes must be 0..=1048576"
                );
                add(churn.payload_bytes, None, None);
            }
            Scenario::HalfClose(config) => {
                validate_list(&config.response_bytes, "response size")?;

                ensure!(
                    (1..=1048576).contains(&config.request_bytes),
                    "request_bytes must be 1..=1048576"
                );

                for &response_bytes in &config.response_bytes {
                    ensure!(
                        (1..=1048576).contains(&response_bytes),
                        "response_bytes must be 1..=1048576"
                    );

                    let spec = HalfClose {
                        request_bytes: config.request_bytes,
                        response_bytes,
                    };

                    add(spec.request_bytes, None, Some(spec));
                }
            }
            Scenario::Proxy(proxy) => {
                let machine = self
                    .machines
                    .upstream
                    .as_ref()
                    .context("tcp_proxy requires [machines.upstream]")?;

                machine.validate(Role::Upstream)?;
                let upstream_threads = proxy.upstream_threads.unwrap_or(self.loadgen_threads());
                validate_worker_threads(upstream_threads, "scenarios.tcp_proxy.upstream_threads")?;
                let endpoint = machine.endpoint(proxy.upstream_port, Role::Upstream)?;

                ensure!(
                    endpoint != address,
                    "proxy and upstream endpoints must differ"
                );

                validate_list(&proxy.profiles, "proxy profile")?;

                ensure!(
                    (1..=1_000_000).contains(&proxy.slow_read_us),
                    "slow_read_us must be 1..=1000000"
                );

                for &profile in &proxy.profiles {
                    let half_close =
                        (profile == ProxyProfile::HalfClose).then_some(HalfClose::PROXY);

                    let chunks = if half_close.is_some() {
                        ensure!(
                            proxy.half_close_cycles_per_client > 0,
                            "half_close_cycles_per_client must be positive"
                        );

                        proxy.half_close_cycles_per_client
                    } else {
                        iterations
                    };

                    let traffic = Traffic {
                        warmup_ms: self.warmup_ms(),
                        profile,
                        slow_read_us: proxy.slow_read_us,
                        chunks,
                    };

                    let params = Upstream {
                        upstream_threads,
                        address: endpoint,
                        traffic,
                    };

                    add(profile.payload_bytes(), Some((machine, params)), half_close);
                }
            }
            _ => anyhow::bail!("unexpected scenario in TCP runtime planner"),
        }

        Ok(())
    }
}
