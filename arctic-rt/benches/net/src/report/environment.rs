use std::collections::BTreeMap;

use anyhow::Result;
use common::TIMEOUT;
use common::probe::Snapshot;
use common::proto::{BufferMode, Plan, Reports, Runtime, Workload};
use orchestrator::{Build, BuildTarget, Libc, worker_parameters};
use serde::Deserialize;
use serde_json::{Value, json};

use super::runtime::{self, Profiles};

pub(super) const RUNTIMES: [(Runtime, &str); 7] = [
    (Runtime::Arctic, "arctic-rt"),
    (Runtime::Tokio, "tokio"),
    (Runtime::TokioUring, "tokio-uring"),
    (Runtime::Monoio, "monoio"),
    (Runtime::Glommio, "glommio"),
    (Runtime::Compio, "compio"),
    (Runtime::Smol, "smol"),
];

#[derive(Debug, Deserialize)]
struct Lockfile {
    package: Vec<Package>,
}

#[derive(Debug, Deserialize)]
struct Package {
    name: String,
    version: String,
    source: Option<String>,
}

#[derive(Debug)]
struct Worker {
    role: &'static str,
    binaries: Vec<&'static str>,
    target: BuildTarget,
    snapshot: Option<Snapshot>,
}

impl Worker {
    fn context(&self, has_tcp: bool, has_udp: bool) -> Value {
        let target = &self.target;
        let distribution = [
            target.distro.as_deref(),
            target.version_id.as_deref(),
            target.codename.as_deref(),
        ]
        .into_iter()
        .flatten()
        .collect::<Vec<_>>()
        .join(" ");

        let libc = match target.libc {
            Libc::Glibc => "glibc",
            Libc::Musl => "musl",
        };

        let mut sections = Vec::new();

        if let Some(data) = &self.snapshot {
            let mut groups = vec![
                ("System", &data.system),
                ("Network interfaces", &data.network),
                ("Worker build", &data.build),
                ("Kernel settings", &data.common),
            ];

            if has_tcp {
                groups.push(("TCP settings", &data.tcp));
            }

            if has_udp && self.role != "upstream" {
                groups.push(("UDP settings", &data.udp));
            }

            for (name, values) in groups {
                let fields: Vec<_> = values.iter().map(|(k, v)| field(k, v)).collect();
                sections.push(json!({"name": name, "fields": fields}));
            }
        }

        json!({
            "role": self.role,
            "sections": sections,
            "binaries": self.binaries.join(", "),
            "target": target.triple,
            "distribution": if distribution.is_empty() { "—" } else { &distribution },
            "kernel": target.kernel_release,
            "libc": format!("{libc} {}", target.libc_version.as_deref().unwrap_or("—")),
        })
    }
}

#[derive(Debug)]
#[cfg_attr(test, derive(Default))]
pub(crate) struct Environment {
    timestamp: u128,
    workers: Vec<Worker>,
    versions: Vec<(Runtime, Package)>,
}

impl Environment {
    pub(crate) fn new<'a>(
        timestamp: u128,
        builds: impl Iterator<Item = Build<'a>>,
        snapshots: BTreeMap<&'static str, Snapshot>,
    ) -> Self {
        let mut versions = Vec::new();

        if let Ok(lock) = toml::from_str::<Lockfile>(include_str!("../../Cargo.lock")) {
            for (runtime, name) in RUNTIMES {
                let mut packages = lock.package.iter().filter(|package| package.name == name);

                // A transitive dependency may introduce a second version of the same crate.
                if let (Some(package), None) = (packages.next(), packages.next()) {
                    versions.push((
                        runtime,
                        Package {
                            name: name.into(),
                            version: package.version.clone(),
                            source: package.source.clone(),
                        },
                    ));
                }
            }
        }

        let mut environment = Self {
            timestamp,
            workers: Vec::new(),
            versions,
        };

        environment.update(builds, snapshots);
        environment
    }

    pub(crate) fn update<'a>(
        &mut self,
        builds: impl Iterator<Item = Build<'a>>,
        mut snapshots: BTreeMap<&'static str, Snapshot>,
    ) -> bool {
        let mut has_changed = false;

        for build in builds {
            let worker = self
                .workers
                .iter_mut()
                .find(|worker| worker.role == build.package);

            if let Some(worker) = worker {
                if let Some(snapshot) = snapshots.remove(build.package) {
                    worker.snapshot = Some(snapshot);
                    has_changed = true;
                }

                if !worker.binaries.contains(&build.binary) {
                    worker.binaries.push(build.binary);
                    has_changed = true;
                }
            } else {
                self.workers.push(Worker {
                    role: build.package,
                    binaries: vec![build.binary],
                    target: build.target.clone(),
                    snapshot: snapshots.remove(build.package),
                });

                has_changed = true;
            }
        }

        has_changed
    }

    pub(super) fn measurement(&self, plan: &Plan) -> Result<Value> {
        let mut machines = BTreeMap::new();
        let mut builds = BTreeMap::new();
        let workers = worker_parameters(&plan.workload)?;
        let profiles: Vec<_> = runtime::settings(plan).collect();

        for params in workers {
            let role = params.role;
            let worker = self.workers.iter().find(|worker| worker.role == role);
            let snapshot = worker.and_then(|worker| worker.snapshot.as_ref());

            let runtime = if role == "server" {
                plan.server_runtime()
            } else {
                Runtime::Tokio
            };

            let source = self
                .package(runtime)
                .and_then(|package| package.source.as_deref());

            let revision = source
                .and_then(|source| source.strip_prefix("git+"))
                .and_then(|source| source.rsplit_once('#'))
                .map(|(_, revision)| revision);

            let sysctls = snapshot.map(|data| {
                let transport = if is_udp(plan) { &data.udp } else { &data.tcp };
                data.common
                    .iter()
                    .chain(transport)
                    .collect::<BTreeMap<_, _>>()
            });

            builds.insert(role, snapshot.map(|data| &data.build));

            machines.insert(
                role,
                json!({
                    "worker": params.binary,
                    "runtime": runtime,
                    "runtime_version": self.runtime_version(runtime),
                    "runtime_revision": revision,
                    "parameters": params.parameters,
                    "target": worker.map(|worker| &worker.target.triple),
                    "system": snapshot.map(|data| &data.system),
                    "network": snapshot.map(|data| &data.network),
                    "sysctls": sysctls,
                }),
            );
        }

        Ok(json!({
            "suite_unix_ms": self.timestamp,
            "build": builds,
            "machines": machines,
            "socket_settings": socket_settings(plan),
            "runtime_settings": profiles,
        }))
    }

    pub(crate) fn context<'a>(&self, plans: impl Iterator<Item = &'a Plan>) -> Value {
        let mut has_tcp = false;
        let mut has_udp = false;
        let mut has_upstream = false;
        let mut profiles = Profiles::default();

        for plan in plans {
            profiles.add(plan);
            has_upstream |= plan.upstream_threads.is_some();

            if is_udp(plan) {
                has_udp = true;
            } else {
                has_tcp = true;
            }
        }

        let workers: Vec<_> = self
            .workers
            .iter()
            .filter(|worker| has_upstream || worker.role != "upstream")
            .map(|worker| worker.context(has_tcp, has_udp))
            .collect();

        let versions: Vec<_> = self
            .versions
            .iter()
            .map(|(_, package)| field(&package.name, &package.version))
            .collect();

        let timestamp = serde_json::to_value(self.timestamp)
            .unwrap_or_else(|_| Value::String(self.timestamp.to_string()));

        json!({
            "timestamp": timestamp,
            "workers": workers,
            "versions": versions,
            "runtime_settings": profiles.rows(),
        })
    }

    fn package(&self, runtime: Runtime) -> Option<&Package> {
        self.versions
            .iter()
            .find(|(candidate, _)| *candidate == runtime)
            .map(|(_, package)| package)
    }

    pub(crate) fn runtime_version(&self, runtime: Runtime) -> Option<&str> {
        Some(&self.package(runtime)?.version)
    }
}

fn is_udp(plan: &Plan) -> bool {
    matches!(
        plan.workload,
        Workload::UdpEcho { .. } | Workload::UdpFlow { .. } | Workload::MultishotUdp { .. }
    )
}

fn field(name: &str, value: &str) -> Value {
    json!({ "name": name, "value": value })
}

pub(super) fn socket_settings(plan: &Plan) -> Vec<Value> {
    let mut settings = vec![field(
        "Socket buffers",
        "No explicit SO_RCVBUF or SO_SNDBUF override by the benchmark",
    )];

    let timeout = TIMEOUT.as_secs();

    if let Workload::MultishotTcp { server, .. } | Workload::MultishotUdp { server, .. } =
        &plan.workload
    {
        let bytes = server.payload_bytes;

        settings.push(field(
            "Receive buffers",
            &format!("recv reuses one buffer per socket. recv_multi uses provided buffers on demand. Each buffer is {bytes} B"),
        ));
    }

    let udp = match &plan.workload {
        Workload::UdpEcho { loadgen, .. } => Some((
            "Unconnected UDP, one receive/send loop",
            format!("reply deadline {} ms per request", loadgen.timeout_ms),
        )),
        Workload::MultishotUdp { loadgen, .. } => Some((
            "Connected UDP socket per client, consecutive ports, ordinary send",
            format!("reply deadline {} ms per request", loadgen.timeout_ms),
        )),
        Workload::UdpFlow { drain_ms, .. } => Some((
            "Connected UDP socket per stream, consecutive ports",
            format!("one task per stream, consecutive ports, {drain_ms} ms drain"),
        )),
        _ => None,
    };

    if let Some((server, client)) = udp {
        settings.push(field(
            "server",
            &format!("{server}, no application retries"),
        ));
        settings.push(field(
            "loadgen",
            &format!("Connected UDP, Tokio send timeout {timeout} s, {client}"),
        ));
        return settings;
    }

    let mut client = format!("TCP_NODELAY=1, Tokio connect and I/O timeouts {timeout} s");

    if let Workload::TcpChurn { loadgen, .. } = &plan.workload {
        if loadgen.is_abrupt {
            client.push_str(", SO_LINGER enabled with zero timeout before close (RST)");
        } else if loadgen.response_bytes.is_some() {
            client.push_str(", shutdown(SHUT_WR) before reading the response");
        }
    }

    settings.push(field("loadgen", &client));

    if let Some(threads) = plan.upstream_threads {
        settings.push(field(
            "upstream",
            &format!("Tokio, {threads} worker threads, TCP_NODELAY=1, I/O timeouts {timeout} s"),
        ));
    }

    let server = match &plan.workload {
        Workload::TcpEcho { server, .. }
        | Workload::TcpChurn { server, .. }
        | Workload::TcpIdle { server, .. } => format!(
            "{} B application buffer per pump, no application I/O timeout",
            server.buffer_bytes
        ),
        Workload::TcpSend(load) => format!(
            "MSG_NOSIGNAL, one reusable {} B buffer per stream, no registered buffers",
            load.payload_bytes
        ),
        Workload::TcpBuffer { server, .. } => {
            let bytes = server.buffer_bytes;

            match server.mode {
                BufferMode::PlainReadWrite | BufferMode::Fixed => format!(
                    "one reusable {bytes} B buffer per stream, read/write or read_fixed/write_fixed"
                ),
                BufferMode::Plain | BufferMode::Provided => format!(
                    "{bytes} B receive buffers, recv or recv_provided, MSG_NOSIGNAL on send"
                ),
            }
        }
        Workload::MultishotTcp { .. } => "ordinary send with MSG_NOSIGNAL".to_owned(),
        _ => return settings,
    };

    settings.push(field("server", &format!("TCP_NODELAY=1, {server}")));
    settings.push(field(
        "Listener",
        "Arctic requests backlog 1024. Other runtimes use their defaults",
    ));
    settings
}

pub(super) fn socket_samples(reports: &Reports) -> Vec<Value> {
    let workers = [
        ("server", Some(&reports.server)),
        ("loadgen", Some(&reports.loadgen)),
        ("upstream", reports.upstream.as_ref()),
    ];

    let mut samples = Vec::new();

    for (role, report) in workers {
        let Some(report) = report else { continue };
        let Some(socket) = report.0.get("socket").and_then(Value::as_object) else {
            continue;
        };

        let options = socket
            .iter()
            .filter(|(name, _)| *name != "sample")
            .map(|(name, value)| match value {
                Value::String(text) => format!("{name}={text}"),
                Value::Null => format!("{name}=unavailable"),
                _ => format!("{name}={value}"),
            })
            .collect::<Vec<_>>()
            .join(", ");

        samples.push(json!({
            "role": role,
            "kind": socket.get("sample").and_then(Value::as_str).unwrap_or("—"),
            "options": options,
        }));
    }

    samples
}
