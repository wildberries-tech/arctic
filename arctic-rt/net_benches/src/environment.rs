use std::collections::{BTreeMap, BTreeSet};

use anyhow::Result;
use net_benches::{ARCTIC_BACKLOG, Runtime, SOCKET_TIMEOUT_SECS, TCP_BUFFER_BYTES};
use serde::Deserialize;
use serde_json::{Value, json};

use crate::remote::Deployment;
use crate::scenario::{Config, Plan, Role, Scenario, Worker};

pub const PROBE: &str = "bench-info";
type Fields = BTreeMap<String, String>;

#[derive(Debug, Default, Deserialize)]
struct Snapshot {
    build: Fields,
    system: Fields,
    network: Fields,
    common: Fields,
    tcp: Fields,
    udp: Fields,
}

#[derive(Debug, Default)]
pub struct Environment {
    timestamp_ms: u128,
    build: Fields,
    machines: BTreeMap<Role, Snapshot>,
}

fn probe<'a>(worker: Worker<'a>, deployment: &mut Deployment<'a>) -> Result<Snapshot> {
    let mut report = deployment.retry(|deployment, _| deployment.start(&worker)?.finish())?;
    Ok(serde_json::from_value(report["metrics"].take())?)
}

impl Environment {
    pub fn collect<'a>(
        plans: &[Plan<'a>],
        config: &Config,
        deployment: &mut Deployment<'a>,
        timestamp_ms: u128,
    ) -> Self {
        let mut machines = BTreeMap::new();

        let workers = plans.iter().flat_map(Plan::workers);

        for worker in workers {
            machines.insert(worker.role, worker.machine);
        }

        let mut env = Self {
            timestamp_ms,
            ..Self::default()
        };

        for (&role, &machine) in &machines {
            let peers: Vec<_> = match role {
                Role::Server => [Role::Loadgen, Role::Upstream].as_slice(),
                Role::Loadgen | Role::Upstream => [Role::Server].as_slice(),
            }
            .iter()
            .filter_map(|peer| machines.get(peer)?.ip)
            .collect();

            let worker = Worker {
                role,
                machine,
                binary: PROBE,
                params: json!({"local": machine.ip, "peers": peers}),
            };

            let mut snapshot = probe(worker, deployment).unwrap_or_else(|error| {
                eprintln!("{role:?} environment unavailable: {error:#}");
                let mut snapshot = Snapshot::default();
                snapshot.system.insert("Probe".into(), "unavailable".into());
                snapshot
            });

            if let Some(ip) = machine.ip {
                snapshot
                    .network
                    .insert("Configured data IP".into(), ip.to_string());
            }

            if env.build.is_empty() {
                env.build = std::mem::take(&mut snapshot.build);
            }

            let mut scenarios = plans
                .iter()
                .filter(|plan| plan.workers().any(|w| w.role == role))
                .map(|plan| &config.runs[plan.run]);

            if !scenarios.clone().any(Scenario::is_udp) {
                snapshot.udp.clear();
            }

            if scenarios.all(Scenario::is_udp) {
                snapshot.tcp.clear();
            }

            env.machines.insert(role, snapshot);
        }

        if env.build.is_empty() {
            env.build.insert(
                "rustc".into(),
                "unavailable (no successful worker probe)".into(),
            );
        }

        env
    }

    pub fn runtime_version(&self, runtime: Runtime) -> Option<&str> {
        let package = match runtime {
            Runtime::Arctic => "arctic-rt",
            Runtime::Tokio => "tokio",
            Runtime::TokioUring => "tokio-uring",
            Runtime::Monoio => "monoio",
            Runtime::Glommio => "glommio",
            Runtime::Compio => "compio",
            Runtime::Smol => "smol",
        };

        // The full build label also includes the git revision for git dependencies.
        self.build
            .get(&format!("Runtime · {package}"))?
            .split_whitespace()
            .next()
    }

    fn build_fields(&self, is_feature: bool) -> Fields {
        let mut build = self.build.clone();
        if let Some(version) = self.runtime_version(Runtime::Tokio) {
            build.insert(
                "Load generator".into(),
                format!("Tokio {version}, multi-thread"),
            );
        }

        if is_feature {
            build.retain(|key, _| !key.starts_with("Runtime · ") || key == "Runtime · arctic-rt");

            if let Some(batch) = build.remove("Arctic wake batch / Tokio and Compio event interval")
            {
                build.insert("Arctic wake batch".into(), batch);
            }
        }

        build
    }

    pub fn measurement(&self, plan: &Plan<'_>, scenario: &Scenario) -> Value {
        let mut machines = BTreeMap::new();

        for worker in plan.workers() {
            let Some(machine) = self.machines.get(&worker.role) else {
                continue;
            };

            let transport = if scenario.is_udp() {
                &machine.udp
            } else {
                &machine.tcp
            };

            let sysctls: BTreeMap<_, _> = machine.common.iter().chain(transport).collect();

            machines.insert(
                worker.role,
                json!({
                    "system": machine.system,
                    "network": machine.network,
                    "sysctls": sysctls,
                    "worker": worker.binary,
                    "parameters": worker.params,
                }),
            );
        }

        json!({
            "suite_unix_ms": self.timestamp_ms,
            "build": self.build_fields(plan.feature.is_some()),
            "machines": machines,
            "socket_settings": socket_settings(plan, scenario),
        })
    }

    pub fn html(&self, is_feature: bool, has_tcp: bool, has_udp: bool) -> Value {
        type Select = fn(&Snapshot) -> &Fields;

        let mut groups = Vec::new();

        let categories: [(&str, Select); 5] = [
            ("Hardware and operating system", |m| &m.system),
            ("Data-plane interfaces", |m| &m.network),
            ("Kernel · common", |m| &m.common),
            ("Kernel · TCP", |m| &m.tcp),
            ("Kernel · UDP", |m| &m.udp),
        ];

        let machines: BTreeMap<_, _> = self
            .machines
            .iter()
            .filter(|(role, _)| !is_feature || **role != Role::Upstream)
            .collect();

        for (title, select) in categories {
            if (!has_udp && title == "Kernel · UDP") || (!has_tcp && title == "Kernel · TCP") {
                continue;
            }

            let keys: BTreeSet<_> = machines.values().flat_map(|m| select(m).keys()).collect();

            if keys.is_empty() {
                continue;
            }

            let mut rows = Vec::new();

            for name in keys {
                let values: Vec<_> = machines
                    .values()
                    .map(|m| select(m).get(name).map(String::as_str).unwrap_or("—"))
                    .collect();

                rows.push(json!({"name": name, "values": values}));
            }

            groups.push(json!({"title": title, "rows": rows}));
        }

        let roles: Vec<_> = machines.keys().collect();

        json!({
            "timestamp": self.timestamp_ms,
            "build": fields(&self.build_fields(is_feature)),
            "roles": roles,
            "groups": groups,
        })
    }
}

pub fn fields(map: &Fields) -> Vec<Value> {
    map.iter()
        .map(|(name, value)| json!({"name": name, "value": value}))
        .collect()
}

pub fn socket_settings(plan: &Plan<'_>, scenario: &Scenario) -> Fields {
    let mut settings = Fields::new();

    settings.insert(
        "Socket buffers".into(),
        "No explicit SO_RCVBUF or SO_SNDBUF override by the benchmark".into(),
    );

    if matches!(scenario, Scenario::TcpMulti(_) | Scenario::UdpMulti(_)) {
        settings.insert("Receive buffers".into(), format!("recv uses one reusable buffer per socket. recv_multi uses provided buffers allocated on demand. Each buffer is {} B", plan.payload_bytes));
    }

    if scenario.is_udp() {
        let is_echo = matches!(scenario, Scenario::UdpEcho(_) | Scenario::UdpMulti(_));

        let mode = if matches!(scenario, Scenario::UdpMulti(_)) {
            "connected socket per client, consecutive ports, ordinary send"
        } else if is_echo {
            "unconnected, one receive/send loop"
        } else {
            "connected socket per stream, consecutive ports"
        };

        settings.insert(
            "server".into(),
            format!("UDP, {mode}, no application retries"),
        );

        let read = if is_echo {
            format!(
                "Tokio reply deadline {} ms per request",
                plan.driver.params["timeout_ms"]
            )
        } else {
            "one task per stream, consecutive ports, orchestrator-controlled drain".into()
        };

        settings.insert(
            "loadgen".into(),
            format!("Connected UDP, Tokio send timeout {SOCKET_TIMEOUT_SECS} s, {read}"),
        );

        return settings;
    }

    let mut client =
        format!("TCP_NODELAY=1, Tokio connect and I/O timeouts {SOCKET_TIMEOUT_SECS} s");

    if matches!(scenario, Scenario::Abrupt(_)) {
        client.push_str(", SO_LINGER enabled with zero timeout before close (RST)");
    } else if plan.half_close.is_some() {
        client.push_str(", shutdown(SHUT_WR) before reading response");
    }

    if let Some(upstream) = plan
        .services
        .iter()
        .find(|worker| worker.role == Role::Upstream)
    {
        let threads = &upstream.params["upstream_threads"];

        settings.insert(
            "upstream".into(),
            format!("Tokio upstream (worker threads: {threads}), TCP_NODELAY=1, Tokio I/O timeouts {SOCKET_TIMEOUT_SECS} s"),
        );
    }

    settings.insert("loadgen".into(), client);

    if plan.feature.is_some() {
        let bytes = plan.payload_bytes;

        let server = match scenario {
            Scenario::TcpMulti(_) => "TCP_NODELAY=1, ordinary send with MSG_NOSIGNAL".into(),
            Scenario::FixedBuffers(spec) => format!(
                "TCP_NODELAY=1, one reusable {} B buffer per stream, read/write or read_fixed/write_fixed",
                spec.buffer_bytes
            ),
            Scenario::ProvidedBuffers(spec) => format!(
                "TCP_NODELAY=1, MSG_NOSIGNAL, {} B receive buffers, Arctic single-shot recv or recv_provided",
                spec.buffer_bytes
            ),
            _ => format!(
                "TCP_NODELAY=1, MSG_NOSIGNAL, one reusable {bytes} B buffer per stream, no registered buffers"
            ),
        };

        settings.insert("server".into(), server);

        settings.insert(
            "Listener".into(),
            format!("Arctic backlog {ARCTIC_BACKLOG}, SO_REUSEADDR + SO_REUSEPORT"),
        );

        return settings;
    }

    settings.insert(
        "server".into(),
        format!("TCP_NODELAY=1 on each stream, {TCP_BUFFER_BYTES} B application buffer per pump, no application I/O timeout"),
    );

    settings.insert(
        "Listener".into(),
        format!("Arctic requests backlog {ARCTIC_BACKLOG} and SO_REUSEADDR + SO_REUSEPORT. Others use runtime defaults"),
    );

    settings
}
