mod features;
mod tcp;
mod udp;

use std::net::{IpAddr, SocketAddr};
use std::path::PathBuf;

use anyhow::{Context, Result, ensure};
use net_benches::{
    BufferMode, DEFAULT_LOADGEN_THREADS, HalfClose, ProxyProfile, Runtime, SendMode,
    validate_worker_threads,
};
use serde::{Deserialize, Deserializer, Serialize};
use serde_json::Value;

use self::features::{SendZc, TcpBuffers, TcpMulti, UdpMulti};
use self::tcp::{TcpConnectionChurn, TcpEcho, TcpHalfClose, TcpIdle, TcpProxy};
use self::udp::{UdpEcho, UdpStream};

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
#[serde(default, deny_unknown_fields)]
struct Measurement {
    repetitions: usize,
    warmup_ms: u64,
    loadgen_threads: usize,
}

impl Default for Measurement {
    fn default() -> Self {
        Self {
            repetitions: 1,
            warmup_ms: 0,
            loadgen_threads: DEFAULT_LOADGEN_THREADS,
        }
    }
}

#[derive(Debug, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct Config {
    machines: Machines,
    #[serde(default)]
    measurement: Measurement,
    #[serde(rename = "scenarios", deserialize_with = "scenarios")]
    pub runs: Vec<Scenario>,
}

fn enabled() -> bool {
    true
}

fn runtimes() -> Vec<Runtime> {
    Runtime::ALL.to_vec()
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
    fn levels(&self) -> &[usize] {
        match self {
            Self::Echo(s) | Self::Streaming(s) => &s.connections,
            Self::Proxy(s) => &s.connections,
            Self::ConnectionChurn(s) | Self::Abrupt(s) => &s.connections,
            Self::HalfClose(s) => &s.connections,
            Self::Idle(s) => &s.connections,
            Self::SendZc(s) => &s.connections,
            Self::TcpMulti(s) => &s.connections,
            Self::ProvidedBuffers(s) | Self::FixedBuffers(s) => &s.connections,
            Self::UdpEcho(s) => &s.clients,
            Self::UdpMulti(s) => &s.clients,
            Self::UdpSend(s) | Self::UdpReceive(s) | Self::UdpBurst(s) => &s.streams,
        }
    }

    pub fn settings(&self, plan: &Plan<'_>) -> Result<Value> {
        let mut settings = serde_json::to_value(self)?;

        // Reports describe the selected level and keep the original scalar JSON fields.
        if self.udp_flow().is_some() {
            settings["streams"] = plan.concurrency.into();
            settings["rate_pps"] = plan.rate_pps.into();
        } else {
            let key = if self.is_udp() {
                "clients"
            } else {
                "connections"
            };

            settings[key] = plan.concurrency.into();
        }

        Ok(settings)
    }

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
    pub concurrency: usize,
    pub rate_pps: usize,
    pub runtime: Runtime,
    pub feature: Option<Feature>,
    pub payload_bytes: usize,
    pub profile: Option<ProxyProfile>,
    pub half_close: Option<HalfClose>,
    pub idle_ms: Option<u64>,
    pub services: Vec<Worker<'a>>,
    pub driver: Worker<'a>,
}

impl<'a> Plan<'a> {
    pub fn same_group(&self, other: &Self) -> bool {
        self.run == other.run
            && self.concurrency == other.concurrency
            && self.rate_pps == other.rate_pps
            && self.profile == other.profile
            && self.payload_bytes == other.payload_bytes
            && self.half_close == other.half_close
    }

    pub fn workers(&self) -> impl Iterator<Item = &Worker<'a>> {
        std::iter::once(&self.driver).chain(&self.services)
    }
}

/// Returns zero-based plan and repetition indices in execution order.
pub fn schedule(plans: &[Plan<'_>], repetitions: usize) -> Vec<(usize, usize)> {
    let mut order = Vec::with_capacity(plans.len() * repetitions);
    let mut start = 0;

    for group in plans.chunk_by(Plan::same_group) {
        let end = start + group.len();

        for repetition in 0..repetitions {
            let first = start + repetition % group.len();
            let indices = (first..end).chain(start..first);
            order.extend(indices.map(|index| (index, repetition)));
        }

        start = end;
    }

    order
}

fn validate_list<T: PartialEq>(values: &[T], name: &str) -> Result<()> {
    ensure!(!values.is_empty(), "empty {name}");

    for (i, value) in values.iter().enumerate() {
        ensure!(!values[..i].contains(value), "duplicate {name}");
    }

    Ok(())
}

impl Config {
    pub fn loadgen_threads(&self) -> usize {
        self.measurement.loadgen_threads
    }

    pub fn warmup_ms(&self) -> u64 {
        self.measurement.warmup_ms
    }

    pub fn repetitions(&self) -> usize {
        self.measurement.repetitions
    }

    pub fn plans(&self) -> Result<Vec<Plan<'_>>> {
        ensure!(
            (1..=100).contains(&self.repetitions()),
            "measurement.repetitions must be in 1..=100"
        );

        ensure!(
            self.warmup_ms() <= 60_000,
            "measurement.warmup_ms must be in 0..=60000"
        );

        validate_worker_threads(self.loadgen_threads(), "measurement.loadgen_threads")?;
        ensure!(!self.runs.is_empty(), "no enabled scenarios");
        self.machines.loadgen.validate(Role::Loadgen)?;
        self.machines.server.validate(Role::Server)?;
        let mut plans = Vec::new();

        for (i, run) in self.runs.iter().enumerate() {
            let levels = run.levels();
            validate_list(levels, "concurrency level").with_context(|| format!("run {}", i + 1))?;

            for &level in levels {
                self.expand(i, run, level, &mut plans)
                    .with_context(|| format!("run {}, concurrency {level}", i + 1))?;
            }
        }

        // In UDP send the load generator is a service rather than the driver.
        for plan in &mut plans {
            let workers = std::iter::once(&mut plan.driver).chain(&mut plan.services);

            for worker in workers.filter(|worker| worker.role == Role::Loadgen) {
                worker.params["loadgen_threads"] = self.loadgen_threads().into();
            }
        }

        Ok(plans)
    }

    fn expand<'a>(
        &'a self,
        run: usize,
        scenario: &Scenario,
        level: usize,
        plans: &mut Vec<Plan<'a>>,
    ) -> Result<()> {
        match scenario {
            Scenario::UdpSend(spec) | Scenario::UdpReceive(spec) | Scenario::UdpBurst(spec) => {
                self.expand_flow(run, spec, scenario, level, plans)
            }
            Scenario::TcpMulti(_) | Scenario::UdpMulti(_) => {
                self.expand_multi(run, scenario, level, plans)
            }
            Scenario::ProvidedBuffers(spec) => {
                let modes = [BufferMode::Plain, BufferMode::Provided];
                self.expand_buffers(run, spec, level, modes, plans)
            }
            Scenario::FixedBuffers(spec) => {
                let modes = [BufferMode::PlainReadWrite, BufferMode::Fixed];
                self.expand_buffers(run, spec, level, modes, plans)
            }
            Scenario::SendZc(spec) => self.expand_send(run, spec, level, plans),
            Scenario::UdpEcho(spec) => self.expand_udp(run, spec, level, plans),
            Scenario::Echo(_)
            | Scenario::Streaming(_)
            | Scenario::Proxy(_)
            | Scenario::Idle(_)
            | Scenario::HalfClose(_)
            | Scenario::ConnectionChurn(_)
            | Scenario::Abrupt(_) => self.expand_tcp(run, scenario, level, plans),
        }
    }
}

////////////////////////////////////////////////////////////////////////////////

#[cfg(test)]
mod tests {
    use net_benches::Runtime;
    use test_case::test_case;

    use super::{Config, Plan, Role, schedule};

    const EXAMPLE: &str = include_str!("../example.toml");

    #[test]
    fn missing_measurement_preserves_plan_order() {
        let mut input: toml::Table = toml::from_str(EXAMPLE).expect("valid example config");
        input.remove("measurement");
        let config: Config = input.try_into().expect("valid config without measurement");
        let plans = config.plans().expect("valid plans");
        let expected: Vec<_> = (0..plans.len()).map(|index| (index, 0)).collect();

        assert_eq!(config.repetitions(), 1);
        assert_eq!(config.warmup_ms(), 0);
        assert_eq!(config.loadgen_threads(), 4);
        assert_eq!(schedule(&plans, config.repetitions()), expected);
    }

    #[test_case(0, false)]
    #[test_case(1, true)]
    #[test_case(256, true)]
    #[test_case(257, false)]
    fn loadgen_thread_limits(threads: i64, is_valid: bool) {
        let mut input: toml::Table = toml::from_str(EXAMPLE).expect("valid example config");
        input["measurement"]["loadgen_threads"] = threads.into();
        let config: Config = input.try_into().expect("valid config syntax");
        assert_eq!(config.plans().is_ok(), is_valid);
    }

    #[test]
    fn upstream_inherits_loadgen_pool_size() {
        let mut input: toml::Table = toml::from_str(EXAMPLE).expect("valid example config");
        input["measurement"]["loadgen_threads"] = 3.into();

        input["scenarios"]["tcp_proxy"]
            .as_table_mut()
            .expect("proxy settings")
            .remove("upstream_threads");

        let config: Config = input.try_into().expect("valid config syntax");
        let plans = config.plans().expect("valid plans");

        let upstream = plans
            .iter()
            .flat_map(|plan| &plan.services)
            .find(|worker| worker.role == Role::Upstream)
            .expect("proxy upstream");

        assert_eq!(upstream.params["upstream_threads"], 3);
    }

    #[test_case(0, true)]
    #[test_case(60_000, true)]
    #[test_case(60_001, false)]
    fn warmup_limits(ms: i64, is_valid: bool) {
        let mut input: toml::Table = toml::from_str(EXAMPLE).expect("valid example config");
        input["measurement"]["warmup_ms"] = ms.into();
        let config: Config = input.try_into().expect("valid config syntax");
        assert_eq!(config.plans().is_ok(), is_valid);
    }

    #[test_case(0, false)]
    #[test_case(1, true)]
    #[test_case(100, true)]
    #[test_case(101, false)]
    fn repetition_limits(repetitions: i64, is_valid: bool) {
        let mut input: toml::Table = toml::from_str(EXAMPLE).expect("valid example config");
        input["measurement"]["repetitions"] = repetitions.into();
        let config: Config = input.try_into().expect("valid config syntax");
        assert_eq!(config.plans().is_ok(), is_valid);
    }

    #[test_case("tcp_echo", "connections")]
    #[test_case("udp_echo", "clients")]
    #[test_case("tcp_recv_multi", "connections")]
    #[test_case("udp_recv_multi", "clients")]
    #[test_case("send_zc", "connections")]
    #[test_case("tcp_fixed_buffers", "connections")]
    #[test_case("tcp_provided_buffers", "connections")]
    fn levels_preserve_order_and_rotate_independently(section: &str, key: &str) {
        let mut input: toml::Table = toml::from_str(EXAMPLE).expect("valid example config");
        let scenarios = input["scenarios"].as_table_mut().expect("scenario table");
        scenarios.retain(|name, _| name == section);
        let spec = &mut scenarios[section];
        spec["enabled"] = true.into();
        spec[key] = vec![8, 1].into();
        spec["payload_bytes"] = 64.into();

        if spec.get("runtimes").is_some() {
            spec["runtimes"] = vec!["arctic", "tokio"].into();
        }

        let config: Config = input.try_into().expect("valid config");
        let plans = config.plans().expect("valid sweep");
        assert_eq!(plans.len(), 4);

        for (plan, level) in plans.iter().zip([8, 8, 1, 1]) {
            assert_eq!(plan.concurrency, level);
            assert_eq!(plan.driver.params[key], level);
            assert_eq!(plan.rate_pps, 0);
            let settings = config.runs[plan.run].settings(plan).expect("run settings");
            assert_eq!(settings[key], level);
            assert!(settings.get("rate_pps").is_none());
        }

        let order = schedule(&plans, 2);

        let expected = [
            (0, 0),
            (1, 0),
            (1, 1),
            (0, 1),
            (2, 0),
            (3, 0),
            (3, 1),
            (2, 1),
        ];

        assert_eq!(order, expected);
    }

    fn flow_config(section: &str, levels: &str) -> Config {
        let input = format!(
            r#"
            [machines.loadgen]
            ssh = "client"
            ip = "10.0.0.1"
            [machines.server]
            ssh = "server"
            ip = "10.0.0.2"
            [scenarios.{section}]
            drain_ms = 100
            runtimes = ["tokio", "arctic"]
            payload_bytes = [512, 64]
            {levels}
            "#
        );

        toml::from_str(&input).expect("valid flow syntax")
    }

    #[test_case("udp_send", "")]
    #[test_case("udp_receive", "")]
    #[test_case("udp_burst", "burst_size = 4\ngap_us = 100")]
    fn udp_levels_select_worker_and_report_settings(section: &str, burst: &str) {
        let levels = format!(
            "port = 65533\ndatagrams = 16\nstreams = [3, 1]\nrates_pps = [10000, 0]\n{burst}"
        );

        let config = flow_config(section, &levels);
        let plans = config.plans().expect("valid UDP levels");
        let groups: Vec<_> = plans.chunk_by(Plan::same_group).collect();
        assert_eq!(groups.len(), 8);

        for (i, group) in groups.iter().enumerate() {
            let streams = [3, 1][i / 4];
            let payload = [512, 64][i / 2 % 2];
            let rate = [10000, 0][i % 2];
            assert_eq!(group.len(), 2);
            assert_eq!(group[0].runtime, Runtime::Tokio);
            assert_eq!(group[1].runtime, Runtime::Arctic);

            for plan in *group {
                assert_eq!(plan.concurrency, streams);
                assert_eq!(plan.payload_bytes, payload);
                assert_eq!(plan.rate_pps, rate);
                let settings = config.runs[plan.run].settings(plan).expect("flow settings");
                assert_eq!(settings["streams"], streams);
                assert_eq!(settings["rate_pps"], rate);
                assert!(settings.get("rates_pps").is_none());

                for worker in plan.workers() {
                    assert_eq!(worker.params["streams"], streams);
                    assert_eq!(worker.params["rate_pps"], rate);
                    assert_eq!(worker.params["datagrams"], 16);
                }
            }
        }
    }

    #[test_case("", 1, 0; "defaults")]
    #[test_case("streams = 1024\nrates_pps = 1000000000", 1024, 1_000_000_000; "scalar maxima")]
    fn udp_scalar_levels(levels: &str, streams: usize, rate: usize) {
        let levels = format!("port = 64512\ndatagrams = 1024\n{levels}");
        let config = flow_config("udp_receive", &levels);
        let plans = config.plans().expect("valid scalar levels");
        assert_eq!(plans.len(), 4);

        for plan in plans {
            assert_eq!(plan.concurrency, streams);
            assert_eq!(plan.rate_pps, rate);
        }
    }

    #[test_case("streams = []"; "empty streams")]
    #[test_case("streams = [1, 2, 1]"; "duplicate streams")]
    #[test_case("streams = [1, 0]"; "zero streams")]
    #[test_case("streams = 1025"; "too many streams")]
    #[test_case("rates_pps = []"; "empty rates")]
    #[test_case("rates_pps = [0, 1, 0]"; "duplicate unlimited")]
    #[test_case("rates_pps = [0, 1000000001]"; "excessive rate")]
    fn invalid_udp_levels(levels: &str) {
        let levels = format!("port = 9005\ndatagrams = 2048\n{levels}");
        let config = flow_config("udp_send", &levels);
        assert!(config.plans().is_err());
    }

    #[test_case("udp_send", "port = 65535\ndatagrams = 2"; "port overflow")]
    #[test_case("udp_receive", "port = 9006\ndatagrams = 1"; "missing datagram")]
    #[test_case("udp_burst", "port = 9007\ndatagrams = 4\nburst_size = 4\ngap_us = 100"; "missing burst")]
    fn insufficient_udp_resources(section: &str, params: &str) {
        let config = flow_config(section, &format!("streams = 2\n{params}"));
        assert!(config.plans().is_err());
    }

    #[test]
    fn schedule_rotates_each_contiguous_group_independently() {
        let config: Config = toml::from_str(EXAMPLE).expect("valid example config");
        let mut plans = config.plans().expect("valid plans");
        assert_eq!(config.repetitions(), 5);
        assert!(schedule(&[], config.repetitions()).is_empty());

        plans.truncate(6);
        plans[3].payload_bytes = 1;
        plans[4].payload_bytes = 1;

        let expected = [
            [(0, 0), (1, 0), (2, 0)],
            [(1, 1), (2, 1), (0, 1)],
            [(2, 2), (0, 2), (1, 2)],
            [(0, 3), (1, 3), (2, 3)],
        ];

        let order = schedule(&plans, 4);
        assert_eq!(&order[..12], expected.as_flattened());

        let second = [
            (3, 0),
            (4, 0),
            (4, 1),
            (3, 1),
            (3, 2),
            (4, 2),
            (4, 3),
            (3, 3),
        ];

        assert_eq!(&order[12..20], second);
        assert_eq!(&order[20..], [(5, 0), (5, 1), (5, 2), (5, 3)]);
    }

    #[test_case("tcp_echo", false; "request response")]
    #[test_case("tcp_streaming", true; "continuous stream")]
    fn direct_workloads_only_need_two_roles(active: &str, is_streaming: bool) {
        let mut input: toml::Table = toml::from_str(EXAMPLE).expect("valid example config");
        let scenarios = input["scenarios"].as_table_mut().expect("scenario table");

        for (name, spec) in scenarios {
            spec["enabled"] = (name == active).into();
        }

        let mut config: Config = input.try_into().expect("valid echo config");
        config.machines.upstream = None;

        let plans = config.plans().expect("valid two-machine plan");
        assert_eq!(plans.len(), 84);
        assert_eq!(plans[0].services.len(), 1);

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
        let mut input: toml::Table = toml::from_str(EXAMPLE).expect("valid example config");
        let scenarios = input["scenarios"].as_table_mut().expect("scenario table");

        for (_, spec) in scenarios {
            spec["enabled"] = true.into();
        }

        let config: Config = input.try_into().expect("valid mixed config");
        let plans = config.plans().expect("valid suite");

        let runtime_count = plans
            .iter()
            .take_while(|plan| plan.feature.is_none())
            .count();

        let features = &plans[runtime_count..];
        let one_way_udp = 3 * 4 * 3 * 5 * 7;
        let send_zc = 4 * 5 * 2;
        let multishot_and_buffers = 4 * 4 * 3 * 2;

        assert_eq!(runtime_count, 588 + one_way_udp);
        assert_eq!(features.len(), send_zc + multishot_and_buffers);
        assert!(features.iter().all(|plan| plan.feature.is_some()));
        let echo = &plans[0];

        let proxies = plans.iter().filter(|plan| plan.profile.is_some());

        for plan in proxies {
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
        let mut config: Config = toml::from_str(EXAMPLE).expect("valid idle config");

        config
            .runs
            .retain(|run| matches!(run, super::Scenario::Idle(_)));

        config.machines.upstream = None;
        let plans = config.plans().expect("idle needs only two machines");
        assert_eq!(plans.len(), 28);
        assert_eq!(plans[27].driver.params["connections"], 50000);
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
    #[test_case("connections = [100, 1000, 10000, 50000]", "connections = 0"; "no idle sockets")]
    #[test_case("connections = [1, 8, 32, 128]", "connections = []"; "empty levels")]
    #[test_case("connections = [1, 8, 32, 128]", "connections = [1, 8, 1]"; "duplicate level")]
    #[test_case("connections = [1, 8, 32, 128]", "connections = [8, 1025]"; "invalid second TCP level")]
    #[test_case("clients = [1, 8, 32, 128]", "clients = [8, 0]"; "invalid second UDP level")]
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
