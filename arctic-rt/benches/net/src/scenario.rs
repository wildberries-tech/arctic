mod io_uring_features;
mod tcp;
mod udp;

use std::hash::{BuildHasher, RandomState};
use std::net::{IpAddr, SocketAddr};
use std::ops::Range;

use anyhow::{Context, Result, ensure};
use common::proto::{BufferMode, Plan, Runtime, Workload};
use common::udp::client_address;
use serde::{Deserialize, Deserializer};

use self::io_uring_features::{SendZc, TcpBuffers, TcpMulti, UdpMulti};
use self::tcp::{TcpConnectionChurn, TcpEcho, TcpHalfClose, TcpIdle, TcpProxy};
use self::udp::{Direction, UdpEcho, UdpStream};

#[derive(Debug, Clone, Copy)]
pub struct Addresses {
    pub server: IpAddr,
    pub loadgen: Option<IpAddr>,
    pub upstream: Option<IpAddr>,
}

#[derive(Debug, Clone, Copy, Deserialize)]
#[serde(default, deny_unknown_fields)]
pub struct Measurement {
    pub repetitions: usize,
    pub warmup_ms: u64,
    pub loadgen_threads: usize,
}

impl Default for Measurement {
    fn default() -> Self {
        Self {
            repetitions: 1,
            warmup_ms: 0,
            loadgen_threads: 4,
        }
    }
}

#[derive(Debug, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct Scenarios {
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

impl Scenarios {
    pub fn plan(&self, addresses: Addresses, measurement: Measurement) -> Result<Schedule> {
        let Measurement {
            repetitions,
            warmup_ms,
            loadgen_threads,
        } = measurement;

        ensure!(repetitions > 0, "measurement.repetitions must be positive");
        ensure!(
            loadgen_threads > 0,
            "measurement.loadgen_threads must be positive"
        );

        let mut schedule = Schedule {
            plans: Vec::new(),
            groups: Vec::new(),
            repetitions,
        };

        let mut runs = 0;

        macro_rules! expand {
            ($name:ident $(, $arg:expr)?) => {
                if let Some(spec) = self.$name.as_ref().filter(|s| s.enabled) {
                    let mut planner = Planner {
                        schedule: &mut schedule,
                        run: runs,
                        scenario: stringify!($name),
                        addresses,
                        warmup_ms,
                        loadgen_threads,
                        upstream_threads: None,
                    };

                    spec.expand(&mut planner $(, $arg)?)
                        .context(concat!("scenarios.", stringify!($name)))?;

                    runs += 1;
                }
            };
        }

        expand!(tcp_echo, false);
        expand!(tcp_streaming, true);
        expand!(tcp_proxy);
        expand!(tcp_connection_churn, false);
        expand!(tcp_half_close);
        expand!(tcp_idle);
        expand!(tcp_abrupt, true);
        expand!(udp_echo);
        expand!(udp_send, Direction::Send);
        expand!(udp_receive, Direction::Receive);
        expand!(udp_burst, Direction::Burst);
        expand!(send_zc);
        expand!(tcp_recv_multi);
        expand!(udp_recv_multi);

        expand!(
            tcp_provided_buffers,
            [BufferMode::Plain, BufferMode::Provided]
        );

        expand!(
            tcp_fixed_buffers,
            [BufferMode::PlainReadWrite, BufferMode::Fixed]
        );

        ensure!(runs > 0, "no enabled scenarios");
        Ok(schedule)
    }
}

#[derive(Debug)]
struct Planner<'a> {
    schedule: &'a mut Schedule,
    run: usize,
    scenario: &'static str,
    addresses: Addresses,
    warmup_ms: u64,
    loadgen_threads: usize,
    upstream_threads: Option<usize>,
}

impl Planner<'_> {
    fn server(&self, port: u16) -> Result<SocketAddr> {
        let ip = self.addresses.server;
        ensure!(!ip.is_unspecified() && port != 0, "invalid server endpoint");
        Ok(SocketAddr::new(ip, port))
    }

    fn upstream(&self, port: u16) -> Result<SocketAddr> {
        let ip = self.addresses.upstream.context("missing upstream IP")?;

        ensure!(
            !ip.is_unspecified() && port != 0,
            "invalid upstream endpoint"
        );

        Ok(SocketAddr::new(ip, port))
    }

    fn udp_peers(&self, port: u16, clients: usize) -> Result<(SocketAddr, SocketAddr)> {
        let server = self.server(port)?;
        let ip = self.addresses.loadgen.context("missing loadgen IP")?;
        ensure!(!ip.is_unspecified(), "invalid loadgen IP");
        ensure!(ip != server.ip(), "UDP endpoints must be distinct");

        ensure!(
            ip.is_ipv4() == server.is_ipv4(),
            "UDP address families must match"
        );

        let last = clients.checked_sub(1).context("missing UDP clients")?;
        client_address(server, last)?;
        Ok((server, SocketAddr::new(ip, port)))
    }

    fn group(&mut self, variants: impl IntoIterator<Item = Workload>) {
        let plans = &mut self.schedule.plans;
        let start = plans.len();

        for workload in variants {
            plans.push(Plan {
                run: self.run,
                scenario: self.scenario.to_owned(),
                loadgen_threads: self.loadgen_threads,
                upstream_threads: self.upstream_threads,
                workload,
            });
        }

        self.schedule.groups.push(start..plans.len());
    }
}

#[derive(Debug)]
pub struct Schedule {
    plans: Vec<Plan>,
    groups: Vec<Range<usize>>,
    repetitions: usize,
}

#[derive(Debug)]
pub struct Attempt {
    pub plan_index: usize,
    pub repetition: usize,
    pub plan: Plan,
}

impl Schedule {
    pub fn groups(&self) -> &[Range<usize>] {
        &self.groups
    }

    pub fn repetitions(&self) -> usize {
        self.repetitions
    }

    /// Base variants before repetition and UDP tag assignment.
    pub fn plans(&self) -> &[Plan] {
        &self.plans
    }

    /// Rotate the first variant independently for each comparison.
    pub fn attempts(&self) -> impl Iterator<Item = Attempt> {
        let order = self.groups.iter().flat_map(|group| {
            (0..self.repetitions).flat_map(move |repetition| {
                let first = group.start + repetition % group.len();
                let indices = (first..group.end).chain(group.start..first);
                indices.map(move |index| (index, repetition))
            })
        });

        let mut tag = RandomState::new().hash_one(()) as u32;

        order.map(move |(plan_index, repetition)| {
            let mut plan = self.plans[plan_index].clone();

            if let Workload::UdpFlow {
                server, loadgen, ..
            } = &mut plan.workload
            {
                // Leave consecutive tags for retries. Warmup packets use the high bit.
                tag = tag.wrapping_add(orchestrator::TAG_STRIDE) & 0x7fff_ffff;
                server.flow.tag = tag;
                loadgen.tag = tag;
            }

            Attempt {
                plan_index,
                repetition,
                plan,
            }
        })
    }
}

fn enabled() -> bool {
    true
}

const DEFAULT_RUNTIMES: [Runtime; 7] = [
    Runtime::Arctic,
    Runtime::Tokio,
    Runtime::TokioUring,
    Runtime::Monoio,
    Runtime::Glommio,
    Runtime::Compio,
    Runtime::Smol,
];

fn runtimes() -> Vec<Runtime> {
    DEFAULT_RUNTIMES.to_vec()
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

fn validate_list<T: PartialEq>(values: &[T], name: &str) -> Result<()> {
    ensure!(!values.is_empty(), "empty {name}");

    for (i, value) in values.iter().enumerate() {
        ensure!(!values[..i].contains(value), "duplicate {name}");
    }

    Ok(())
}

////////////////////////////////////////////////////////////////////////////////

#[cfg(test)]
mod tests {
    use std::assert_matches;
    use std::collections::HashSet;
    use std::net::{IpAddr, Ipv4Addr};

    use anyhow::Result;
    use common::proto::{BufferMode, SendMode, Workload};
    use serde_json::{Value, from_value, json};
    use test_case::test_case;

    use super::{Addresses, Measurement, Scenarios, Schedule};

    const ADDRESSES: Addresses = Addresses {
        server: IpAddr::V4(Ipv4Addr::new(10, 0, 0, 2)),
        loadgen: Some(IpAddr::V4(Ipv4Addr::new(10, 0, 0, 1))),
        upstream: Some(IpAddr::V4(Ipv4Addr::new(10, 0, 0, 3))),
    };

    fn schedule(sections: Value, measurement: Value) -> Result<Schedule> {
        let scenarios: Scenarios = from_value(sections)?;
        scenarios.plan(ADDRESSES, from_value(measurement)?)
    }

    #[test]
    fn rotates_within_each_group() -> Result<()> {
        let sections = json!({
            "tcp_echo": {"enabled":false, "port":0, "connections":0, "requests_per_connection":0},
            "udp_echo": {"port":9000, "clients":1, "requests_per_client":10, "timeout_ms":100,
                "payload_bytes":[64,512], "runtimes":["tokio","arctic","smol"]}
        });

        let schedule = schedule(sections, json!({"repetitions":3}))?;
        assert!(schedule.plans().iter().all(|p| p.run == 0));

        let order: Vec<_> = schedule
            .attempts()
            .map(|a| (a.plan_index, a.repetition))
            .collect();

        let expected = [
            (0, 0),
            (1, 0),
            (2, 0),
            (1, 1),
            (2, 1),
            (0, 1),
            (2, 2),
            (0, 2),
            (1, 2),
            (3, 0),
            (4, 0),
            (5, 0),
            (4, 1),
            (5, 1),
            (3, 1),
            (5, 2),
            (3, 2),
            (4, 2),
        ];

        assert_eq!(order, expected);
        Ok(())
    }

    #[test_case(None, 8)]
    #[test_case(Some(2), 2)]
    fn proxy_and_direct_tcp(threads: Option<usize>, expected: usize) -> Result<()> {
        let sections = json!({
            "tcp_proxy":{"port":9000,"upstream_port":9001,"upstream_threads":threads,
                "connections":1,"requests_per_connection":10,"runtimes":["tokio"]},
            "tcp_connection_churn":{"port":9000,"connections":1,"cycles_per_client":2,"payload_bytes":0,"runtimes":["tokio"]},
            "tcp_half_close":{"port":9000,"connections":1,"cycles_per_client":2,"request_bytes":8,"response_bytes":32,"runtimes":["tokio"]},
            "tcp_idle":{"port":9000,"connections":65535,"idle_ms":500,"runtimes":["tokio"]},
            "tcp_abrupt":{"port":9000,"connections":1,"cycles_per_client":2,"runtimes":["tokio"]}
        });

        let schedule = schedule(sections, json!({"loadgen_threads":8}))?;
        let plans = schedule.plans();
        assert_eq!(plans.len(), 10);

        assert!(
            plans[..6]
                .iter()
                .all(|p| p.upstream_threads == Some(expected))
        );

        assert!(plans[6..].iter().all(|p| p.upstream_threads.is_none()));

        for plan in &plans[..5] {
            let Workload::TcpEcho {
                server,
                loadgen,
                upstream: Some(upstream),
            } = &plan.workload
            else {
                anyhow::bail!("expected proxy echo");
            };

            assert_eq!(server.upstream, Some(upstream.address));

            assert_eq!(
                loadgen.traffic.expect("traffic").profile,
                upstream.traffic.profile
            );

            assert_eq!(upstream.traffic.chunks, 10);
        }

        let Workload::TcpChurn {
            server,
            loadgen,
            upstream: Some(upstream),
        } = &plans[5].workload
        else {
            anyhow::bail!("expected proxy half-close");
        };

        assert!(server.half_close.is_none());
        assert_eq!(loadgen.payload_bytes, 4096);
        assert_eq!(loadgen.response_bytes, Some(65536));
        assert_eq!(loadgen.cycles_per_client, 32);
        assert_eq!(upstream.traffic.chunks, 32);
        assert_matches!(&plans[6].workload, Workload::TcpChurn { loadgen, .. } if loadgen.payload_bytes == 0);
        assert_matches!(&plans[7].workload, Workload::TcpChurn { server, .. } if server.half_close.is_some());
        assert_matches!(&plans[8].workload, Workload::TcpIdle { idle_ms: 500, .. });
        assert_matches!(&plans[9].workload, Workload::TcpChurn { server, loadgen, .. } if server.is_abrupt && loadgen.is_abrupt);
        Ok(())
    }

    #[test]
    fn udp_attempts_pair_endpoints_and_isolate_packets() -> Result<()> {
        let flow = json!({"port":9000,"datagrams":64,"drain_ms":10,"payload_bytes":64,
        "rates_pps":[1000,0],"runtimes":["tokio","smol"]});

        let mut burst = flow.clone();
        burst["burst_size"] = json!(8);
        burst["gap_us"] = json!(100);
        let sections = json!({"udp_send":flow,"udp_receive":flow,"udp_burst":burst});
        let schedule = schedule(sections, json!({"repetitions":2}))?;
        let mut tags = HashSet::new();

        for attempt in schedule.attempts() {
            let Workload::UdpFlow {
                server, loadgen, ..
            } = attempt.plan.workload
            else {
                anyhow::bail!("expected UDP flow");
            };

            let flow = server.flow;
            assert_eq!(flow.local, loadgen.peer);
            assert_eq!(flow.peer, loadgen.local);
            assert_eq!(flow.is_sender, attempt.plan.run == 0);
            assert_ne!(flow.is_sender, loadgen.is_sender);
            assert_eq!(flow.burst.is_some(), attempt.plan.run == 2);
            assert_eq!(flow.tag, loadgen.tag);
            assert!(flow.tag < 1 << 31);

            for retry in 0..orchestrator::TAG_STRIDE {
                let tag = flow.tag.wrapping_add(retry) & 0x7fff_ffff;
                assert!(tags.insert(tag));
            }
        }

        assert_eq!(tags.len(), 24 * orchestrator::TAG_STRIDE as usize);
        Ok(())
    }

    #[test]
    fn feature_pairs() -> Result<()> {
        let buffers = json!({"port":9000,"connections":1,"requests_per_connection":2,"buffer_bytes":128,"payload_bytes":64});

        let sections = json!({
            "tcp_fixed_buffers":buffers,"tcp_provided_buffers":buffers,
            "tcp_recv_multi":{"port":9000,"connections":1,"requests_per_connection":2,"payload_bytes":64},
            "udp_recv_multi":{"port":9000,"clients":2,"requests_per_client":2,"timeout_ms":100,"payload_bytes":64},
            "send_zc":{"port":9000,"connections":1,"bytes_per_connection":128,"payload_bytes":64}
        });

        let schedule = schedule(sections, json!({}))?;
        let plans = schedule.plans();
        assert_eq!(plans.len(), 10);
        assert_matches!(&plans[0].workload, Workload::TcpSend(load) if load.mode == SendMode::Send);
        assert_matches!(&plans[1].workload, Workload::TcpSend(load) if load.mode == SendMode::SendZc);

        for (i, is_multi) in [false, true].into_iter().enumerate() {
            assert_matches!(&plans[2+i].workload, Workload::MultishotTcp { server, .. } if server.is_multi == is_multi);
            assert_matches!(&plans[4+i].workload, Workload::MultishotUdp { server, loadgen } if server.is_multi == is_multi && loadgen.local.is_some());
        }

        let modes = [
            BufferMode::Plain,
            BufferMode::Provided,
            BufferMode::PlainReadWrite,
            BufferMode::Fixed,
        ];

        for (plan, mode) in plans[6..].iter().zip(modes) {
            assert_matches!(&plan.workload, Workload::TcpBuffer { server, .. } if server.mode == mode);
        }

        Ok(())
    }

    #[test]
    fn plans_large_workloads() -> Result<()> {
        let measurement = json!({"repetitions":101, "warmup_ms":60001, "loadgen_threads":257});

        let buffers = json!({
            "port":9000, "connections":128, "requests_per_connection":1,
            "buffer_bytes":2097152, "payload_bytes":1048577
        });

        let sections = json!({
            "tcp_echo":{"port":9000,"connections":4096,"requests_per_connection":30000,
                "payload_bytes":1048577,"runtimes":["arctic"]},
            "tcp_fixed_buffers":buffers, "tcp_provided_buffers":buffers,
            "send_zc":{"port":9000,"connections":512,"bytes_per_connection":2097152,"payload_bytes":2097152},
            "udp_echo":{"port":9000,"clients":2048,"requests_per_client":1,"timeout_ms":60001,
                "payload_bytes":64,"runtimes":["arctic"]},
            "udp_burst":{"port":9000,"streams":2048,"datagrams":100000002,"burst_size":2,
                "gap_us":60000001,"drain_ms":0,"rates_pps":[1000000001],"payload_bytes":64,"runtimes":["arctic"]}
        });

        let schedule = schedule(sections, measurement)?;
        assert_eq!(schedule.attempts().count(), 9 * 101);
        Ok(())
    }

    #[test_case(json!({"repetitions":0}))]
    #[test_case(json!({"loadgen_threads":0}))]
    fn rejects_measurement(value: Value) -> Result<()> {
        let measurement: Measurement = from_value(value)?;

        let scenarios: Scenarios =
            from_value(json!({"tcp_idle":{"port":1,"connections":1,"idle_ms":10}}))?;

        assert!(scenarios.plan(ADDRESSES, measurement).is_err());
        Ok(())
    }

    #[test_case(json!({}); "empty")]
    #[test_case(json!({"udp_burst":{"port":1,"datagrams":9,"burst_size":0,"gap_us":1,"drain_ms":10,"payload_bytes":64}}); "zero burst size")]
    #[test_case(json!({"tcp_fixed_buffers":{"port":1,"connections":1,"requests_per_connection":1,"buffer_bytes":1073741825,"payload_bytes":64}}); "fixed registration size")]
    #[test_case(json!({"tcp_idle":{"enabled":false,"port":1,"connections":1,"idle_ms":10}}); "disabled")]
    #[test_case(json!({"tcp_abrupt":{"port":1,"connections":1,"cycles_per_client":1,"payload_bytes":0}}); "empty abrupt")]
    #[test_case(json!({"udp_send":{"port":65535,"streams":2,"datagrams":8,"drain_ms":10,"payload_bytes":64}}); "port overflow")]
    #[test_case(json!({"udp_burst":{"port":1,"datagrams":9,"burst_size":2,"gap_us":1,"drain_ms":10,"payload_bytes":64}}); "partial burst")]
    #[test_case(json!({"send_zc":{"port":1,"connections":1,"bytes_per_connection":9,"payload_bytes":2}}); "partial send")]
    #[test_case(json!({"tcp_provided_buffers":{"port":1,"connections":1,"requests_per_connection":2,"buffer_bytes":64,"payload_bytes":64}}); "no incremental read")]
    fn rejects_scenarios(value: Value) -> Result<()> {
        let scenarios: Scenarios = from_value(value)?;
        assert!(scenarios.plan(ADDRESSES, Measurement::default()).is_err());
        Ok(())
    }
}
