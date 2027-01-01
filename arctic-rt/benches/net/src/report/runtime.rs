use std::collections::{BTreeMap, BTreeSet};

use common::proto::{BufferMode, Plan, Runtime, Workload};
use common::{EVENT_INTERVAL, SQ_ENTRIES};
use serde::Serialize;
use serde_json::{Value, json};

#[derive(Debug, PartialEq, Serialize)]
pub(super) struct Settings {
    role: &'static str,
    runtime: Runtime,
    executor: &'static str,
    worker_threads: usize,
    driver: &'static str,
    options: BTreeMap<&'static str, Value>,
}

impl Settings {
    fn server(plan: &Plan) -> Self {
        let runtime = plan.server_runtime();
        let mut options = BTreeMap::new();
        let has_timers = matches!(plan.workload, Workload::UdpFlow { .. });

        if !matches!(runtime, Runtime::Tokio | Runtime::Smol) {
            options.insert("sq_entries", json!(SQ_ENTRIES));
            options.insert("cq_size", json!("auto"));
            options.insert("expected_cq_entries", json!(2 * SQ_ENTRIES));
        }

        if matches!(runtime, Runtime::Arctic | Runtime::Compio) {
            for flag in [
                "single_issuer",
                "coop_taskrun",
                "taskrun_flag",
                "defer_taskrun",
            ] {
                options.insert(flag, json!(false));
            }
        }

        let (executor, driver) = match runtime {
            Runtime::Arctic => {
                options.insert("wake_batch_size", json!(EVENT_INTERVAL));
                options.insert("sqpoll", json!(false));
                options.insert("submit_all", json!(false));

                if let Workload::TcpBuffer { server, .. } = &plan.workload {
                    options.insert("buffer_mode", json!(server.mode));

                    if server.mode == BufferMode::Fixed {
                        options.insert("fixed_buffers", json!(server.connections));
                        options.insert("fixed_buffer_bytes", json!(server.buffer_bytes));
                    }
                }

                ("current thread", "io_uring")
            }
            Runtime::Tokio => {
                options.insert("event_interval", json!(EVENT_INTERVAL));
                options.insert("enable_io", json!(true));
                options.insert("enable_time", json!(has_timers));
                ("current thread + LocalSet", "Mio / epoll")
            }
            Runtime::TokioUring => {
                options.insert("uring_builder", json!("default"));
                ("Tokio current thread + LocalSet", "io_uring")
            }
            Runtime::Monoio => {
                options.insert("enable_timer", json!(has_timers));
                ("current thread", "IoUringDriver")
            }
            Runtime::Glommio => ("LocalExecutor", "io_uring + socket readiness"),
            Runtime::Compio => {
                options.insert("event_interval", json!(EVENT_INTERVAL));
                options.insert("polling_fallback", json!(false));
                ("current thread", "io_uring proactor")
            }
            Runtime::Smol => ("LocalExecutor", "async-io / epoll"),
        };

        Self {
            role: "server",
            runtime,
            executor,
            worker_threads: 1,
            driver,
            options,
        }
    }

    fn tokio(role: &'static str, worker_threads: usize) -> Self {
        Self {
            role,
            runtime: Runtime::Tokio,
            executor: "multi-thread",
            worker_threads,
            driver: "Mio / epoll",
            options: BTreeMap::from([("enable_all", json!(true))]),
        }
    }
}

pub(super) fn settings(plan: &Plan) -> impl Iterator<Item = Settings> {
    let upstream = plan
        .upstream_threads
        .map(|n| Settings::tokio("upstream", n));

    [
        Settings::server(plan),
        Settings::tokio("loadgen", plan.loadgen_threads),
    ]
    .into_iter()
    .chain(upstream)
}

#[derive(Debug, Default)]
pub(super) struct Profiles<'a>(Vec<(Settings, BTreeSet<&'a str>)>);

impl<'a> Profiles<'a> {
    pub fn add(&mut self, plan: &'a Plan) {
        for profile in settings(plan) {
            let existing = self.0.iter_mut().find(|(settings, _)| *settings == profile);

            if let Some((_, scenarios)) = existing {
                scenarios.insert(&plan.scenario);
            } else {
                self.0
                    .push((profile, BTreeSet::from([plan.scenario.as_str()])));
            }
        }
    }

    pub fn rows(self) -> Vec<Value> {
        self.0
            .into_iter()
            .map(|(profile, scenarios)| {
                let mut row = json!(profile);
                row["scenarios"] = json!(scenarios);
                row
            })
            .collect()
    }
}

////////////////////////////////////////////////////////////////////////////////

#[cfg(test)]
mod tests {
    use std::net::SocketAddr;

    use common::proto::{BufferMode, BufferServer, EchoLoad, Runtime, Workload};
    use test_case::test_case;

    use crate::fixtures::{plan, udp_send};

    use super::Settings;

    #[test_case(Runtime::Arctic, true)]
    #[test_case(Runtime::Tokio, false)]
    #[test_case(Runtime::TokioUring, true)]
    #[test_case(Runtime::Monoio, true)]
    #[test_case(Runtime::Glommio, true)]
    #[test_case(Runtime::Compio, true)]
    #[test_case(Runtime::Smol, false)]
    fn ring_settings_only_for_ring_drivers(runtime: Runtime, has_ring: bool) {
        let profile = Settings::server(&udp_send(runtime, 1, 0));
        assert_eq!(profile.worker_threads, 1);
        assert_eq!(profile.options.contains_key("sq_entries"), has_ring);

        assert_eq!(
            profile.options.contains_key("expected_cq_entries"),
            has_ring
        );
    }

    #[test_case(Runtime::Monoio, "enable_timer")]
    #[test_case(Runtime::Tokio, "enable_time")]
    fn udp_flows_enable_timers(runtime: Runtime, key: &str) {
        let profile = Settings::server(&udp_send(runtime, 1, 0));
        assert_eq!(profile.options[key], true);
    }

    #[test]
    fn fixed_buffer_pool_matches_connections() {
        let address = SocketAddr::from(([127, 0, 0, 1], 9000));

        let workload = Workload::TcpBuffer {
            server: BufferServer {
                address,
                connections: 8,
                buffer_bytes: 65536,
                mode: BufferMode::Fixed,
            },
            loadgen: EchoLoad {
                address,
                connections: 8,
                requests_per_connection: 10,
                payload_bytes: 4096,
                warmup_ms: 0,
                streaming_echo: false,
                traffic: None,
            },
        };

        let profile = Settings::server(&plan(0, "tcp_fixed_buffers", workload));
        assert_eq!(profile.options["fixed_buffers"], 8);
        assert_eq!(profile.options["fixed_buffer_bytes"], 65536);
    }
}
