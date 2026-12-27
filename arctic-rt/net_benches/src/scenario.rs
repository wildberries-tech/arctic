use std::collections::BTreeMap;
use std::net::{IpAddr, SocketAddr};
use std::path::PathBuf;

use anyhow::{Context, Result, ensure};
use net_benches::{EchoLoad, EchoServer, Runtime};
use serde::{Deserialize, Serialize};
use serde_json::{Value, json};

#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "lowercase")]
pub enum Role {
    Loadgen,
    Server,
    Upstream,
}

#[derive(Debug, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct Machine {
    pub role: Role,
    pub ssh: String,
    pub ssh_port: Option<u16>,
    pub identity_file: Option<PathBuf>,
    pub ip: Option<IpAddr>,
}

#[derive(Debug, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct Config {
    machines: BTreeMap<String, Machine>,
    pub runs: Vec<Scenario>,
}

fn runtimes() -> Vec<Runtime> {
    Runtime::ALL.to_vec()
}

fn payloads() -> Vec<usize> {
    vec![4096, 8192, 16384]
}

fn sizes<'de, D: serde::Deserializer<'de>>(input: D) -> Result<Vec<usize>, D::Error> {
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
#[serde(tag = "scenario", rename_all = "snake_case", deny_unknown_fields)]
pub enum Scenario {
    TcpEcho {
        server: String,
        loadgen: String,
        port: u16,
        connections: usize,
        #[serde(default = "runtimes")]
        runtimes: Vec<Runtime>,
        #[serde(default = "payloads", deserialize_with = "sizes")]
        payload_bytes: Vec<usize>,
        requests_per_connection: u32,
    },
}

#[derive(Debug)]
pub struct Worker<'a> {
    pub machine: &'a Machine,
    pub binary: &'static str,
    pub params: Value,
}

#[derive(Debug)]
pub struct Plan<'a> {
    pub run: usize,
    pub runtime: Runtime,
    pub payload_bytes: usize,
    pub services: Vec<Worker<'a>>,
    pub driver: Worker<'a>,
}

impl Config {
    pub fn plans(&self) -> Result<Vec<Plan<'_>>> {
        ensure!(!self.runs.is_empty(), "no runs configured");

        for (name, machine) in &self.machines {
            let is_valid = !machine.ssh.is_empty()
                && !machine.ssh.starts_with('-')
                && !machine.ssh.contains(char::is_whitespace);

            ensure!(is_valid, "{name}: invalid SSH destination");
            ensure!(machine.ssh_port != Some(0), "{name}: invalid SSH port");
        }

        let mut plans = Vec::new();

        for (i, run) in self.runs.iter().enumerate() {
            self.expand(i, run, &mut plans)
                .with_context(|| format!("run {}", i + 1))?;
        }

        Ok(plans)
    }

    fn machine(&self, name: &str, role: Role) -> Result<&Machine> {
        let machine = self
            .machines
            .get(name)
            .with_context(|| format!("unknown machine: {name}"))?;

        ensure!(
            machine.role == role,
            "{name}: expected {role:?}, got {:?}",
            machine.role
        );

        Ok(machine)
    }

    fn expand<'a>(
        &'a self,
        run: usize,
        scenario: &Scenario,
        plans: &mut Vec<Plan<'a>>,
    ) -> Result<()> {
        match scenario {
            Scenario::TcpEcho {
                server,
                loadgen,
                port,
                connections,
                runtimes,
                payload_bytes,
                requests_per_connection,
            } => {
                let server = self.machine(server, Role::Server)?;
                let loadgen = self.machine(loadgen, Role::Loadgen)?;
                let ip = server.ip.context("server needs a benchmark ip")?;

                ensure!(
                    !ip.is_unspecified() && *port != 0,
                    "invalid server endpoint"
                );

                ensure!(
                    (1..=1024).contains(connections),
                    "connections must be 1..=1024"
                );

                ensure!(!runtimes.is_empty(), "empty runtimes");
                ensure!(!payload_bytes.is_empty(), "empty payload_bytes");

                for (i, runtime) in runtimes.iter().enumerate() {
                    ensure!(!runtimes[..i].contains(runtime), "duplicate runtime");
                }

                ensure!(
                    *requests_per_connection > 0,
                    "requests_per_connection must be positive"
                );

                let address = SocketAddr::new(ip, *port);

                for (i, &size) in payload_bytes.iter().enumerate() {
                    ensure!(
                        (1..=1048576).contains(&size),
                        "payload_bytes must be 1..=1048576"
                    );
                    ensure!(
                        !payload_bytes[..i].contains(&size),
                        "duplicate payload size"
                    );

                    for &runtime in runtimes {
                        let load = EchoLoad {
                            address,
                            connections: *connections,
                            payload_bytes: size,
                            requests_per_connection: *requests_per_connection,
                        };

                        plans.push(Plan {
                            run,
                            runtime,
                            payload_bytes: size,
                            services: vec![Worker {
                                machine: server,
                                binary: "tcp-echo-server",
                                params: json!(EchoServer { address, runtime }),
                            }],
                            driver: Worker {
                                machine: loadgen,
                                binary: "tcp-echo-loadgen",
                                params: json!(load),
                            },
                        });
                    }
                }

                Ok(())
            }
        }
    }
}

////////////////////////////////////////////////////////////////////////////////

#[cfg(test)]
mod tests {
    use test_case::test_case;

    use super::Config;

    const EXAMPLE: &str = include_str!("../example.toml");

    #[test]
    fn echo_only_needs_two_roles() {
        let mut config: Config = toml::from_str(EXAMPLE).expect("valid example config");
        config.machines.remove("backend");

        let plans = config.plans().expect("valid two-machine plan");
        let plan = &plans[0];
        assert_eq!(plan.services.len(), 1);
        assert_eq!(plans.len(), 21);
        let address = &plan.services[0].params["address"];
        assert_eq!(address, &plan.driver.params["address"]);
    }

    #[test_case("\"client\"", "\"backend\""; "wrong role")]
    #[test_case("\"echo\"", "\"missing\""; "unknown machine")]
    #[test_case("[4096, 8192, 16384]", "0"; "empty payload")]
    #[test_case("4096", "8192"; "duplicate size")]
    #[test_case("\"arctic\"", "\"tokio\""; "duplicate runtime")]
    fn invalid_runs_are_rejected_before_build(from: &str, to: &str) {
        let input = EXAMPLE.replace(from, to);
        let config: Config = toml::from_str(&input).expect("valid TOML");
        assert!(config.plans().is_err());
    }
}
