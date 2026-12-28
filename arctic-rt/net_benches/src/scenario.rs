use std::net::{IpAddr, SocketAddr};
use std::path::PathBuf;

use anyhow::{Context, Result, ensure};
use net_benches::{ChurnLoad, EchoLoad, ProxyProfile, Runtime, TcpServer, Traffic, Upstream};
use serde::{Deserialize, Deserializer, Serialize};
use serde_json::{Value, json};

#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize)]
#[serde(rename_all = "lowercase")]
pub enum Role {
    Loadgen,
    Server,
    Upstream,
}

#[derive(Debug, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct Machine {
    pub ssh: String,
    pub ssh_port: Option<u16>,
    pub identity_file: Option<PathBuf>,
    ip: Option<IpAddr>,
}

impl Machine {
    fn validate(&self, role: Role) -> Result<()> {
        let is_valid = !self.ssh.is_empty()
            && !self.ssh.starts_with('-')
            && !self.ssh.contains(char::is_whitespace);

        ensure!(is_valid, "{role:?}: invalid SSH destination");
        ensure!(self.ssh_port != Some(0), "{role:?}: invalid SSH port");
        Ok(())
    }

    fn endpoint(&self, port: u16, role: Role) -> Result<SocketAddr> {
        let ip = self
            .ip
            .with_context(|| format!("{role:?} needs a benchmark ip"))?;

        ensure!(
            !ip.is_unspecified() && port != 0,
            "invalid {role:?} endpoint"
        );

        Ok(SocketAddr::new(ip, port))
    }
}

#[derive(Debug, Deserialize)]
#[serde(deny_unknown_fields)]
struct Machines {
    loadgen: Machine,
    server: Machine,
    upstream: Option<Machine>,
}

#[derive(Debug, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct Config {
    machines: Machines,
    #[serde(rename = "scenarios", deserialize_with = "scenarios")]
    pub runs: Vec<Scenario>,
}

fn enabled() -> bool {
    true
}

fn runtimes() -> Vec<Runtime> {
    Runtime::ALL.to_vec()
}

fn payloads() -> Vec<usize> {
    vec![4096, 8192, 16384]
}

fn profiles() -> Vec<ProxyProfile> {
    ProxyProfile::ALL.to_vec()
}

fn slow_read_us() -> u64 {
    1000
}

fn sizes<'de, D: Deserializer<'de>>(input: D) -> Result<Vec<usize>, D::Error> {
    #[derive(Debug, Deserialize)]
    #[serde(untagged)]
    enum Sizes {
        Single(usize),
        Multiple(Vec<usize>),
    }

    Ok(match Sizes::deserialize(input)? {
        Sizes::Single(size) => vec![size],
        Sizes::Multiple(sizes) => sizes,
    })
}

#[derive(Debug, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct TcpEcho {
    #[serde(default = "enabled")]
    enabled: bool,
    port: u16,
    connections: usize,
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
    enabled: bool,
    port: u16,
    upstream_port: u16,
    connections: usize,
    requests_per_connection: u32,
    #[serde(default = "runtimes")]
    runtimes: Vec<Runtime>,
    #[serde(default = "profiles")]
    profiles: Vec<ProxyProfile>,
    #[serde(default = "slow_read_us")]
    slow_read_us: u64,
}

fn churn_payload() -> usize {
    64
}

#[derive(Debug, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct TcpConnectionChurn {
    #[serde(default = "enabled")]
    enabled: bool,
    port: u16,
    connections: usize,
    cycles_per_client: u32,
    #[serde(default = "churn_payload")]
    payload_bytes: usize,
    #[serde(default = "runtimes")]
    runtimes: Vec<Runtime>,
}

#[derive(Debug, Serialize)]
#[serde(tag = "scenario")]
pub enum Scenario {
    #[serde(rename = "tcp_echo")]
    Echo(TcpEcho),
    #[serde(rename = "tcp_streaming")]
    Streaming(TcpEcho),
    #[serde(rename = "tcp_proxy")]
    Proxy(TcpProxy),
    #[serde(rename = "tcp_connection_churn")]
    ConnectionChurn(TcpConnectionChurn),
}

fn scenarios<'de, D: Deserializer<'de>>(input: D) -> Result<Vec<Scenario>, D::Error> {
    #[derive(Debug, Deserialize)]
    #[serde(deny_unknown_fields)]
    struct Sections {
        tcp_echo: Option<TcpEcho>,
        tcp_streaming: Option<TcpEcho>,
        tcp_proxy: Option<TcpProxy>,
        tcp_connection_churn: Option<TcpConnectionChurn>,
    }

    let sections = Sections::deserialize(input)?;
    let mut runs = Vec::new();

    if let Some(echo) = sections.tcp_echo.filter(|s| s.enabled) {
        runs.push(Scenario::Echo(echo));
    }

    if let Some(streaming) = sections.tcp_streaming.filter(|s| s.enabled) {
        runs.push(Scenario::Streaming(streaming));
    }

    if let Some(proxy) = sections.tcp_proxy.filter(|s| s.enabled) {
        runs.push(Scenario::Proxy(proxy));
    }

    if let Some(churn) = sections.tcp_connection_churn.filter(|s| s.enabled) {
        runs.push(Scenario::ConnectionChurn(churn));
    }

    Ok(runs)
}

#[derive(Debug)]
pub struct Worker<'a> {
    pub role: Role,
    pub machine: &'a Machine,
    pub binary: &'static str,
    pub params: Value,
}

#[derive(Debug)]
pub struct Plan<'a> {
    pub run: usize,
    pub runtime: Runtime,
    pub payload_bytes: usize,
    pub profile: Option<ProxyProfile>,
    pub services: Vec<Worker<'a>>,
    pub driver: Worker<'a>,
}

fn validate_list<T: PartialEq>(values: &[T], name: &str) -> Result<()> {
    ensure!(!values.is_empty(), "empty {name}");

    for (i, value) in values.iter().enumerate() {
        ensure!(!values[..i].contains(value), "duplicate {name}");
    }

    Ok(())
}

impl Config {
    pub fn plans(&self) -> Result<Vec<Plan<'_>>> {
        ensure!(!self.runs.is_empty(), "no enabled scenarios");
        self.machines.loadgen.validate(Role::Loadgen)?;
        self.machines.server.validate(Role::Server)?;
        let mut plans = Vec::new();

        for (i, run) in self.runs.iter().enumerate() {
            self.expand(i, run, &mut plans)
                .with_context(|| format!("run {}", i + 1))?;
        }

        Ok(plans)
    }

    fn expand<'a>(
        &'a self,
        run: usize,
        scenario: &Scenario,
        plans: &mut Vec<Plan<'a>>,
    ) -> Result<()> {
        let (port, connections, iterations, runtimes) = match scenario {
            Scenario::Echo(s) | Scenario::Streaming(s) => (
                s.port,
                s.connections,
                s.requests_per_connection,
                &s.runtimes,
            ),
            Scenario::Proxy(s) => (
                s.port,
                s.connections,
                s.requests_per_connection,
                &s.runtimes,
            ),
            Scenario::ConnectionChurn(s) => {
                (s.port, s.connections, s.cycles_per_client, &s.runtimes)
            }
        };

        let server = &self.machines.server;
        let address = server.endpoint(port, Role::Server)?;
        validate_list(runtimes, "runtime")?;
        ensure!(
            (1..=1024).contains(&connections),
            "connections must be 1..=1024"
        );

        if matches!(scenario, Scenario::ConnectionChurn(_)) {
            ensure!(iterations > 0, "cycles_per_client must be positive");
        } else {
            ensure!(iterations > 0, "requests_per_connection must be positive");
        }

        let mut add = |size, backend: Option<(&'a Machine, Upstream)>| {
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
                        upstream
                    }),
                });

                let (binary, params) = if let Scenario::ConnectionChurn(churn) = scenario {
                    let load = ChurnLoad {
                        address,
                        connections,
                        payload_bytes: size,
                        cycles_per_client: churn.cycles_per_client,
                    };

                    ("tcp-churn-loadgen", json!(load))
                } else {
                    let load = EchoLoad {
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
                    run,
                    runtime,
                    payload_bytes: size,
                    profile: traffic.map(|t| t.profile),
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
                    add(size, None);
                }
            }
            Scenario::ConnectionChurn(churn) => {
                ensure!(
                    churn.payload_bytes <= 1048576,
                    "payload_bytes must be 0..=1048576"
                );
                add(churn.payload_bytes, None);
            }
            Scenario::Proxy(proxy) => {
                let machine = self
                    .machines
                    .upstream
                    .as_ref()
                    .context("tcp_proxy requires [machines.upstream]")?;
                machine.validate(Role::Upstream)?;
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
                    let traffic = Traffic {
                        profile,
                        slow_read_us: proxy.slow_read_us,
                        chunks: iterations,
                    };

                    let params = Upstream {
                        address: endpoint,
                        traffic,
                    };
                    add(profile.payload_bytes(), Some((machine, params)));
                }
            }
        }

        Ok(())
    }
}

////////////////////////////////////////////////////////////////////////////////

#[cfg(test)]
mod tests {
    use test_case::test_case;

    use super::{Config, Role};

    const EXAMPLE: &str = include_str!("../example.toml");

    #[test_case("tcp_echo", "tcp_streaming"; "request response")]
    #[test_case("tcp_streaming", "tcp_echo"; "continuous stream")]
    fn direct_workloads_only_need_two_roles(active: &str, disabled: &str) {
        let mut input: toml::Table = toml::from_str(EXAMPLE).expect("valid example config");
        input["scenarios"]["tcp_proxy"]["enabled"] = false.into();
        input["scenarios"][disabled]["enabled"] = false.into();
        input["scenarios"]["tcp_connection_churn"]["enabled"] = false.into();
        let mut config: Config = input.try_into().expect("valid echo config");
        config.machines.upstream = None;

        let plans = config.plans().expect("valid two-machine plan");
        assert_eq!(plans.len(), 21);
        assert_eq!(plans[0].services.len(), 1);
        let is_streaming = active == "tcp_streaming";
        assert_eq!(plans[0].driver.params["streaming_echo"], is_streaming);
    }

    #[test]
    fn proxy_requires_upstream() {
        let mut config: Config = toml::from_str(EXAMPLE).expect("valid example config");
        config.machines.upstream = None;
        assert!(config.plans().is_err());
    }

    #[test]
    fn scenarios_share_machines() {
        let config: Config = toml::from_str(EXAMPLE).expect("valid example config");
        let plans = config.plans().expect("valid suite");
        assert_eq!(plans.len(), 84);
        let echo = &plans[0];

        for plan in &plans[42..77] {
            let backend = &plan.services[0];
            let proxy = &plan.services[1];
            assert_eq!(backend.role, Role::Upstream);
            assert!(std::ptr::eq(echo.driver.machine, plan.driver.machine));
            assert!(std::ptr::eq(echo.services[0].machine, proxy.machine));
            assert_eq!(backend.params["address"], proxy.params["upstream"]);
            assert_eq!(proxy.params["address"], plan.driver.params["address"]);
        }
    }

    #[test_case("cycles_per_client = 256", "cycles_per_client = 0"; "empty churn")]
    #[test_case("enabled = true", "enabled = false"; "all disabled")]
    #[test_case("[4096, 8192, 16384]", "0"; "empty payload")]
    #[test_case("4096", "8192"; "duplicate size")]
    #[test_case("\"arctic\"", "\"tokio\""; "duplicate runtime")]
    fn invalid_runs_are_rejected_before_build(from: &str, to: &str) {
        let input = EXAMPLE.replace(from, to);
        let config: Config = toml::from_str(&input).expect("valid TOML");
        assert!(config.plans().is_err());
    }
}
