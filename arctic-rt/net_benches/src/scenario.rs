use std::hash::{BuildHasher, RandomState};
use std::net::{IpAddr, SocketAddr};
use std::path::PathBuf;

use anyhow::{Context, Result, ensure};
use net_benches::{
    BufferMode, BufferServer, Burst, ChurnLoad, EchoLoad, HalfClose, IdleLoad, MultiServer,
    MultiWork, ProxyProfile, Runtime, SendLoad, SendMode, TcpServer, Traffic, UdpFlow,
    UdpFlowServer, UdpLoad, UdpServer, Upstream, client_address,
};
use serde::{Deserialize, Deserializer, Serialize};
use serde_json::{Value, json};

#[derive(Debug, Clone, Copy, PartialEq, Eq, PartialOrd, Ord, Serialize)]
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
    pub ip: Option<IpAddr>,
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
    enabled: bool,
    port: u16,
    connections: usize,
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
    enabled: bool,
    port: u16,
    connections: usize,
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
    enabled: bool,
    port: u16,
    connections: usize,
    idle_ms: u64,
    #[serde(default = "runtimes")]
    runtimes: Vec<Runtime>,
}

#[derive(Debug, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct UdpEcho {
    #[serde(default = "enabled")]
    enabled: bool,
    port: u16,
    clients: usize,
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
    enabled: bool,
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

#[derive(Debug, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct SendZc {
    #[serde(default = "enabled")]
    enabled: bool,
    port: u16,
    connections: usize,
    bytes_per_connection: usize,
    #[serde(deserialize_with = "sizes")]
    payload_bytes: Vec<usize>,
}

#[derive(Debug, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct TcpMulti {
    #[serde(default = "enabled")]
    enabled: bool,
    port: u16,
    connections: usize,
    requests_per_connection: u32,
    #[serde(deserialize_with = "sizes")]
    payload_bytes: Vec<usize>,
}

#[derive(Debug, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct UdpMulti {
    #[serde(default = "enabled")]
    enabled: bool,
    port: u16,
    clients: usize,
    requests_per_client: u32,
    timeout_ms: u64,
    #[serde(deserialize_with = "sizes")]
    payload_bytes: Vec<usize>,
}

#[derive(Debug, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct TcpBuffers {
    #[serde(default = "enabled")]
    enabled: bool,
    port: u16,
    connections: usize,
    requests_per_connection: u32,
    pub buffer_bytes: usize,
    #[serde(deserialize_with = "sizes")]
    payload_bytes: Vec<usize>,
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
    #[serde(rename = "tcp_half_close")]
    HalfClose(TcpHalfClose),
    #[serde(rename = "tcp_idle")]
    Idle(TcpIdle),
    #[serde(rename = "tcp_abrupt")]
    Abrupt(TcpConnectionChurn),
    #[serde(rename = "udp_echo")]
    UdpEcho(UdpEcho),
    #[serde(rename = "udp_send")]
    UdpSend(UdpStream),
    #[serde(rename = "udp_receive")]
    UdpReceive(UdpStream),
    #[serde(rename = "udp_burst")]
    UdpBurst(UdpStream),
    #[serde(rename = "send_zc")]
    SendZc(SendZc),
    #[serde(rename = "tcp_recv_multi")]
    TcpMulti(TcpMulti),
    #[serde(rename = "udp_recv_multi")]
    UdpMulti(UdpMulti),
    #[serde(rename = "tcp_provided_buffers")]
    ProvidedBuffers(TcpBuffers),
    #[serde(rename = "tcp_fixed_buffers")]
    FixedBuffers(TcpBuffers),
}

impl Scenario {
    pub fn is_udp(&self) -> bool {
        matches!(self, Self::UdpEcho(_) | Self::UdpMulti(_)) || self.udp_flow().is_some()
    }

    pub fn udp_flow(&self) -> Option<&UdpStream> {
        match self {
            Self::UdpSend(spec) | Self::UdpReceive(spec) | Self::UdpBurst(spec) => Some(spec),
            _ => None,
        }
    }
}

fn scenarios<'de, D: Deserializer<'de>>(input: D) -> Result<Vec<Scenario>, D::Error> {
    #[derive(Debug, Deserialize)]
    #[serde(deny_unknown_fields)]
    struct Sections {
        tcp_echo: Option<TcpEcho>,
        tcp_streaming: Option<TcpEcho>,
        tcp_proxy: Option<TcpProxy>,
        tcp_connection_churn: Option<TcpConnectionChurn>,
        tcp_half_close: Option<TcpHalfClose>,
        tcp_idle: Option<TcpIdle>,
        tcp_abrupt: Option<TcpConnectionChurn>,
        udp_echo: Option<UdpEcho>,
        udp_send: Option<UdpStream>,
        udp_receive: Option<UdpStream>,
        udp_burst: Option<UdpStream>,
        send_zc: Option<SendZc>,
        tcp_recv_multi: Option<TcpMulti>,
        udp_recv_multi: Option<UdpMulti>,
        tcp_provided_buffers: Option<TcpBuffers>,
        tcp_fixed_buffers: Option<TcpBuffers>,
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

    if let Some(spec) = sections.tcp_half_close.filter(|s| s.enabled) {
        runs.push(Scenario::HalfClose(spec));
    }

    if let Some(idle) = sections.tcp_idle.filter(|s| s.enabled) {
        runs.push(Scenario::Idle(idle));
    }

    if let Some(abrupt) = sections.tcp_abrupt.filter(|s| s.enabled) {
        runs.push(Scenario::Abrupt(abrupt));
    }

    if let Some(udp) = sections.udp_echo.filter(|s| s.enabled) {
        runs.push(Scenario::UdpEcho(udp));
    }

    if let Some(send) = sections.udp_send.filter(|s| s.enabled) {
        runs.push(Scenario::UdpSend(send));
    }

    if let Some(receive) = sections.udp_receive.filter(|s| s.enabled) {
        runs.push(Scenario::UdpReceive(receive));
    }

    if let Some(burst) = sections.udp_burst.filter(|s| s.enabled) {
        runs.push(Scenario::UdpBurst(burst));
    }

    if let Some(spec) = sections.send_zc.filter(|s| s.enabled) {
        runs.push(Scenario::SendZc(spec));
    }

    if let Some(spec) = sections.tcp_recv_multi.filter(|s| s.enabled) {
        runs.push(Scenario::TcpMulti(spec));
    }

    if let Some(spec) = sections.udp_recv_multi.filter(|s| s.enabled) {
        runs.push(Scenario::UdpMulti(spec));
    }

    if let Some(spec) = sections.tcp_provided_buffers.filter(|s| s.enabled) {
        runs.push(Scenario::ProvidedBuffers(spec));
    }

    if let Some(spec) = sections.tcp_fixed_buffers.filter(|s| s.enabled) {
        runs.push(Scenario::FixedBuffers(spec));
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

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Feature {
    Send(SendMode),
    Buffer(BufferMode),
    Recv,
    RecvMulti,
}

impl Feature {
    pub fn name(self) -> &'static str {
        match self {
            Self::Send(mode) => mode.name(),
            Self::Buffer(mode) => mode.name(),
            Self::Recv => "recv",
            Self::RecvMulti => "recv_multi",
        }
    }
}

#[derive(Debug)]
pub struct Plan<'a> {
    pub run: usize,
    pub runtime: Runtime,
    pub feature: Option<Feature>,
    pub payload_bytes: usize,
    pub profile: Option<ProxyProfile>,
    pub half_close: Option<HalfClose>,
    pub idle_ms: Option<u64>,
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

    fn expand_send<'a>(
        &'a self,
        run: usize,
        spec: &SendZc,
        plans: &mut Vec<Plan<'a>>,
    ) -> Result<()> {
        let address = self.machines.server.endpoint(spec.port, Role::Server)?;

        ensure!(
            (1..=256).contains(&spec.connections),
            "send_zc connections must be 1..=256"
        );

        validate_list(&spec.payload_bytes, "send_zc payload size")?;
        let bytes = spec.bytes_per_connection;

        ensure!(
            bytes > 0 && bytes.checked_mul(spec.connections).is_some(),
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
                    address,
                    connections: spec.connections,
                    bytes_per_connection: bytes,
                    payload_bytes,
                    mode,
                });

                plans.push(Plan {
                    run,
                    runtime: Runtime::Arctic,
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

    fn expand_buffers<'a>(
        &'a self,
        run: usize,
        spec: &TcpBuffers,
        modes: [BufferMode; 2],
        plans: &mut Vec<Plan<'a>>,
    ) -> Result<()> {
        let address = self.machines.server.endpoint(spec.port, Role::Server)?;
        let connections = spec.connections;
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

    fn expand_multi<'a>(
        &'a self,
        run: usize,
        scenario: &Scenario,
        plans: &mut Vec<Plan<'a>>,
    ) -> Result<()> {
        let (port, clients, iterations, sizes, work) = match scenario {
            Scenario::TcpMulti(s) => (
                s.port,
                s.connections,
                s.requests_per_connection,
                s.payload_bytes.as_slice(),
                MultiWork::Tcp,
            ),
            Scenario::UdpMulti(s) => {
                ensure!((1..=60000).contains(&s.timeout_ms), "invalid UDP timeout");
                let peer = self.machines.loadgen.endpoint(s.port, Role::Loadgen)?;

                let work = MultiWork::Udp {
                    peer,
                    clients: s.clients,
                };

                (
                    s.port,
                    s.clients,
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

    fn expand_flow<'a>(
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

    fn expand_udp<'a>(
        &'a self,
        run: usize,
        spec: &UdpEcho,
        plans: &mut Vec<Plan<'a>>,
    ) -> Result<()> {
        let server = &self.machines.server;
        let address = server.endpoint(spec.port, Role::Server)?;
        validate_list(&spec.runtimes, "runtime")?;
        validate_list(&spec.payload_bytes, "UDP payload size")?;

        ensure!(
            (1..=1024).contains(&spec.clients),
            "clients must be 1..=1024"
        );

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
                address,
                local: None,
                clients: spec.clients,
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

    fn expand<'a>(
        &'a self,
        run: usize,
        scenario: &Scenario,
        plans: &mut Vec<Plan<'a>>,
    ) -> Result<()> {
        let (port, connections, iterations, runtimes) = match scenario {
            Scenario::UdpSend(spec) | Scenario::UdpReceive(spec) | Scenario::UdpBurst(spec) => {
                return self.expand_flow(run, spec, scenario, plans);
            }
            Scenario::TcpMulti(_) | Scenario::UdpMulti(_) => {
                return self.expand_multi(run, scenario, plans);
            }
            Scenario::ProvidedBuffers(spec) => {
                let modes = [BufferMode::Plain, BufferMode::Provided];
                return self.expand_buffers(run, spec, modes, plans);
            }
            Scenario::FixedBuffers(spec) => {
                let modes = [BufferMode::PlainReadWrite, BufferMode::Fixed];
                return self.expand_buffers(run, spec, modes, plans);
            }
            Scenario::SendZc(spec) => return self.expand_send(run, spec, plans),
            Scenario::UdpEcho(spec) => return self.expand_udp(run, spec, plans),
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
            Scenario::Idle(s) => (s.port, s.connections, 1, &s.runtimes),
            Scenario::HalfClose(s) => (s.port, s.connections, s.cycles_per_client, &s.runtimes),
            Scenario::ConnectionChurn(s) | Scenario::Abrupt(s) => {
                (s.port, s.connections, s.cycles_per_client, &s.runtimes)
            }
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
            Scenario::UdpEcho(_)
            | Scenario::UdpSend(_)
            | Scenario::UdpReceive(_)
            | Scenario::UdpBurst(_)
            | Scenario::TcpMulti(_)
            | Scenario::UdpMulti(_)
            | Scenario::ProvidedBuffers(_)
            | Scenario::FixedBuffers(_)
            | Scenario::SendZc(_) => {
                anyhow::bail!("unexpected scenario in TCP runtime planner")
            }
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
                        profile,
                        slow_read_us: proxy.slow_read_us,
                        chunks,
                    };

                    let params = Upstream {
                        address: endpoint,
                        traffic,
                    };

                    add(profile.payload_bytes(), Some((machine, params)), half_close);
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
        input["scenarios"]["tcp_half_close"]["enabled"] = false.into();
        input["scenarios"]["tcp_idle"]["enabled"] = false.into();
        input["scenarios"]["tcp_abrupt"]["enabled"] = false.into();
        input["scenarios"]["udp_echo"]["enabled"] = false.into();
        input["scenarios"]["udp_send"]["enabled"] = false.into();
        input["scenarios"]["udp_receive"]["enabled"] = false.into();
        input["scenarios"]["udp_burst"]["enabled"] = false.into();
        let mut config: Config = input.try_into().expect("valid echo config");
        config.machines.upstream = None;

        let plans = config.plans().expect("valid two-machine plan");
        assert_eq!(plans.len(), 21);
        assert_eq!(plans[0].services.len(), 1);
        let is_streaming = active == "tcp_streaming";
        assert_eq!(plans[0].driver.params["streaming_echo"], is_streaming);
    }

    #[test_case("tcp_fixed_buffers", "payload_bytes", 16385; "oversized fixed payload")]
    #[test_case("tcp_fixed_buffers", "connections", 0; "empty fixed pool")]
    #[test_case("tcp_provided_buffers", "buffer_bytes", 0; "empty receive buffer")]
    #[test_case("tcp_provided_buffers", "payload_bytes", 16384; "no room for incremental reads")]
    #[test_case("tcp_provided_buffers", "requests_per_connection", 1; "no buffer reuse")]
    #[test_case("tcp_recv_multi", "payload_bytes", 0; "empty TCP chunk")]
    #[test_case("udp_recv_multi", "payload_bytes", 7; "short UDP datagram")]
    #[test_case("udp_recv_multi", "port", 65535; "UDP port range overflow")]
    fn invalid_receive_configuration(section: &str, key: &str, value: i64) {
        let mut input: toml::Table = toml::from_str(EXAMPLE).expect("valid example config");
        let spec = &mut input["scenarios"][section];
        spec["enabled"] = true.into();
        spec[key] = value.into();
        let config: Config = input.try_into().expect("valid TOML");
        assert!(config.plans().is_err());
    }

    #[test_case("connections", 0; "empty send group")]
    #[test_case("bytes_per_connection", 0; "empty send")]
    #[test_case("bytes_per_connection", 65537; "partial chunk")]
    #[test_case("payload_bytes", 0; "empty chunk")]
    #[test_case("payload_bytes", 2097152; "oversized chunk")]
    fn invalid_send_configuration(key: &str, value: i64) {
        let mut input: toml::Table = toml::from_str(EXAMPLE).expect("valid example config");
        let send = &mut input["scenarios"]["send_zc"];
        send["enabled"] = true.into();
        send[key] = value.into();
        let config: Config = input.try_into().expect("valid TOML");
        assert!(config.plans().is_err());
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
        assert_eq!(plans.len(), 210);
        let echo = &plans[0];

        for plan in &plans[42..84] {
            let backend = &plan.services[0];
            let proxy = &plan.services[1];
            assert_eq!(backend.role, Role::Upstream);
            assert!(std::ptr::eq(echo.driver.machine, plan.driver.machine));
            assert!(std::ptr::eq(echo.services[0].machine, proxy.machine));
            assert_eq!(backend.params["address"], proxy.params["upstream"]);
            assert_eq!(proxy.params["address"], plan.driver.params["address"]);
        }
    }

    #[test]
    fn idle_connections_are_not_limited_by_loadgen_threads() {
        let input = EXAMPLE.replace("connections = 1000", "connections = 10000");
        let mut config: Config = toml::from_str(&input).expect("valid idle config");

        config
            .runs
            .retain(|run| matches!(run, super::Scenario::Idle(_)));

        config.machines.upstream = None;
        let plans = config.plans().expect("idle needs only two machines");
        assert_eq!(plans.len(), 7);
        assert_eq!(plans[0].driver.params["connections"], 10000);
        assert_eq!(plans[0].idle_ms, Some(5000));
    }

    #[test_case("payload_bytes = 64", "payload_bytes = 0"; "empty abrupt echo")]
    #[test_case("[64, 512, 1200]", "7"; "missing UDP header")]
    #[test_case("[64, 512, 1200]", "65508"; "oversized UDP datagram")]
    #[test_case("burst_size = 512", "burst_size = 0"; "empty UDP burst")]
    #[test_case("burst_size = 512", "burst_size = 513"; "partial UDP burst")]
    #[test_case("gap_us = 1000", "gap_us = 0"; "no UDP burst gap")]
    #[test_case("gap_us = 1000", "gap_us = 60000001"; "excessive UDP burst gap")]
    #[test_case("gap_us = 1000", ""; "missing UDP burst gap")]
    #[test_case("drain_ms = 100", "drain_ms = 0"; "no UDP drain")]
    #[test_case("datagrams = 100000", "datagrams = 0"; "empty UDP flow")]
    #[test_case("10.0.0.1", "10.0.0.2"; "identical UDP endpoints")]
    #[test_case("timeout_ms = 100", "timeout_ms = 0"; "no UDP timeout")]
    #[test_case("idle_ms = 5000", "idle_ms = 0"; "no idle time")]
    #[test_case("connections = 1000", "connections = 0"; "no idle sockets")]
    #[test_case("cycles_per_client = 256", "cycles_per_client = 0"; "empty churn")]
    #[test_case("request_bytes = 4096", "request_bytes = 0"; "empty half-close request")]
    #[test_case("[4096, 65536, 1048576]", "[4096, 4096]"; "duplicate half-close response")]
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
