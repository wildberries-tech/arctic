use anyhow::{Context, Result, bail, ensure};
use common::proto::{ChurnLoad, Metrics, Plan, Reports, UdpFlow, Workload};
use common::tcp::is_streaming;
use serde::Deserialize;
use serde_json::Value;

const MIB: f64 = 1_048_576.;

pub(crate) fn metrics(plan: &Plan, reports: &Reports) -> Result<Metrics> {
    let driver = &reports.loadgen.0;
    let service = &reports.server.0;

    let has_upstream = match &plan.workload {
        Workload::TcpEcho { upstream, .. } | Workload::TcpChurn { upstream, .. } => {
            upstream.is_some()
        }
        _ => false,
    };

    ensure!(
        has_upstream == reports.upstream.is_some(),
        "upstream report does not match plan"
    );

    match &plan.workload {
        Workload::TcpSend(_) => send(service, driver),
        Workload::UdpFlow {
            server, loadgen, ..
        } => {
            ensure!(
                server.flow.is_sender != loadgen.is_sender,
                "invalid UDP flow direction"
            );

            if server.flow.is_sender {
                udp_flow(&server.flow, service, driver)
            } else {
                udp_flow(&server.flow, driver, service)
            }
        }
        Workload::TcpChurn { loadgen, .. } => churn(loadgen, reports),
        Workload::TcpIdle { .. } => {
            let mut result = Metrics::deserialize(driver)?;

            let Metrics::Idle {
                verified_connections,
                idle_cpu_percent,
                rss_kib,
                ..
            } = &mut result
            else {
                bail!("expected idle metrics");
            };

            ensure!(
                service["accepted"] == *verified_connections,
                "idle connection count mismatch"
            );

            *idle_cpu_percent = service["idle_cpu_percent"]
                .as_f64()
                .context("missing idle CPU time")?;

            *rss_kib = service["rss_kib"].as_u64().context("missing idle RSS")?;
            Ok(result)
        }
        Workload::UdpEcho { .. } | Workload::MultishotUdp { .. } => {
            let result = Metrics::deserialize(driver)?;

            ensure!(
                matches!(result, Metrics::UdpEcho { .. }),
                "expected UDP echo metrics"
            );

            Ok(result)
        }
        Workload::TcpEcho { loadgen, .. } => {
            let streaming =
                loadgen.streaming_echo || loadgen.traffic.is_some_and(|t| is_streaming(t.profile));

            echo(driver, streaming)
        }
        Workload::MultishotTcp { .. } => echo(driver, true),
        Workload::TcpBuffer { loadgen, .. } => {
            let result = echo(driver, false)?;

            let requests = driver["requests"]
                .as_u64()
                .context("missing request count")?;

            // The buffer worker discards warmup blocks before counting received bytes.
            let bytes = requests
                .checked_mul(loadgen.payload_bytes as u64)
                .context("byte count overflow")?;

            ensure!(service["received_bytes"] == bytes, "incomplete TCP echo");
            Ok(result)
        }
    }
}

fn echo(driver: &Value, is_stream: bool) -> Result<Metrics> {
    match (is_stream, Metrics::deserialize(driver)?) {
        (true, result @ Metrics::Stream { .. }) | (false, result @ Metrics::Exchange { .. }) => {
            Ok(result)
        }
        (true, _) => bail!("expected TCP stream metrics"),
        (false, _) => bail!("expected TCP exchange metrics"),
    }
}

fn warmup_count(driver: &Value, field: &str, warmup_ms: u64) -> Result<u64> {
    match driver.get(field) {
        None if warmup_ms == 0 => Ok(0),
        value => value
            .and_then(Value::as_u64)
            .with_context(|| format!("missing or invalid {field}")),
    }
}

fn churn(load: &ChurnLoad, reports: &Reports) -> Result<Metrics> {
    let driver = &reports.loadgen.0;
    let result = Metrics::deserialize(driver)?;

    let completed = match result {
        Metrics::Churn {
            completed_connections,
            ..
        } if load.response_bytes.is_none() => completed_connections,
        Metrics::HalfClose {
            completed_connections,
            errors,
            incomplete_responses,
            ..
        } if load.response_bytes.is_some() => {
            ensure!(
                errors == 0 && incomplete_responses == 0,
                "{errors} half-close errors, {incomplete_responses} incomplete responses"
            );

            completed_connections
        }
        _ => bail!("connection metrics do not match churn workload"),
    };

    // Only the load generator separates warmup cycles from measured cycles.
    let warmup = warmup_count(driver, "warmup_connections", load.warmup_ms)?;

    let check = |service: &Value, role: &str, field: &str| -> Result<()> {
        let count = service[field]
            .as_u64()
            .with_context(|| format!("missing {role} {field}"))?;

        let measured = count
            .checked_sub(warmup)
            .with_context(|| format!("{role} {field} count {count} below warmup count {warmup}"))?;

        ensure!(
            measured == completed,
            "{role} {field} count {measured} but loadgen completed {completed} cycles"
        );
        Ok(())
    };

    check(&reports.server.0, "server", "accepted")?;

    if load.is_abrupt {
        check(&reports.server.0, "server", "resets")?;
    }

    if let Some(upstream) = &reports.upstream {
        check(&upstream.0, "upstream", "accepted")?;
    }

    Ok(result)
}

fn send(sender: &Value, receiver: &Value) -> Result<Metrics> {
    let bytes = receiver["received_bytes"]
        .as_u64()
        .context("missing byte count")?;

    let elapsed = receiver["elapsed_s"]
        .as_f64()
        .context("missing receiver time")?;

    let cpu = sender["cpu_s"]
        .as_f64()
        .context("missing sender CPU time")?;

    let operations = sender["operations"]
        .as_u64()
        .context("missing send count")?;

    ensure!(
        bytes > 0 && sender["sent_bytes"] == bytes,
        "TCP byte count mismatch"
    );

    ensure!(
        elapsed > 0. && cpu >= 0. && operations > 0,
        "invalid send metrics"
    );

    let mib = bytes as f64 / MIB;

    Ok(Metrics::Send {
        delivered_mib_per_s: mib / elapsed,
        cpu_ms_per_gib: cpu * 1_024_000. / mib,
        elapsed_ms: elapsed * 1000.,
        operations,
    })
}

fn udp_flow(flow: &UdpFlow, sender: &Value, receiver: &Value) -> Result<Metrics> {
    let sent = sender["sent"].as_u64().context("missing UDP send count")?;

    let received = receiver["received"]
        .as_u64()
        .context("missing UDP receive count")?;

    let send_s = sender["send_s"]
        .as_f64()
        .context("missing UDP send duration")?;

    let receive_s = receiver["receive_s"]
        .as_f64()
        .context("missing UDP receive duration")?;

    ensure!(
        sent == u64::from(flow.datagrams) && send_s > 0.,
        "incomplete UDP send"
    );

    ensure!(
        received > 0 && received <= sent,
        "invalid UDP delivery count {received}/{sent}"
    );

    let complete_bursts_percent = if let Some(burst) = flow.burst {
        let count = flow
            .datagrams
            .checked_div(burst.size)
            .context("invalid UDP burst size")?;

        let complete = receiver["complete_bursts"]
            .as_u64()
            .context("missing complete burst count")?;

        ensure!(
            count > 0 && receiver["bursts"] == count && complete <= u64::from(count),
            "invalid UDP burst count"
        );

        Some(complete as f64 * 100. / f64::from(count))
    } else {
        None
    };

    // Compare local durations, never timestamps from different machines.
    let delivered_per_s = received as f64 / send_s.max(receive_s);

    Ok(Metrics::UdpFlow {
        complete_bursts_percent,
        sent_per_s: sent as f64 / send_s,
        delivered_per_s,
        delivered_bytes_per_s: delivered_per_s * flow.payload_bytes as f64,
        loss_percent: (sent - received) as f64 * 100. / sent as f64,
    })
}

pub(super) trait MetricExt {
    fn score_inputs(&self) -> Vec<f64>;
    fn observations(&self) -> Vec<f64>;
}

impl MetricExt for Metrics {
    // Score each rate once, regardless of how many units the charts display.
    fn score_inputs(&self) -> Vec<f64> {
        match *self {
            Self::Exchange {
                requests_per_s,
                p50_rtt_us,
                p99_rtt_us,
                ..
            } => {
                vec![requests_per_s, -p50_rtt_us, -p99_rtt_us]
            }
            Self::Stream {
                upload_bytes_per_s,
                download_bytes_per_s,
                ..
            } => {
                vec![upload_bytes_per_s + download_bytes_per_s]
            }
            Self::Churn {
                connections_per_s,
                mean_connect_us,
                mean_cycle_us,
                ..
            } => {
                vec![connections_per_s, -mean_connect_us, -mean_cycle_us]
            }
            Self::HalfClose {
                connections_per_s,
                mean_ttfb_us,
                mean_cycle_us,
                ..
            } => {
                vec![connections_per_s, -mean_ttfb_us, -mean_cycle_us]
            }
            Self::Idle { .. } => {
                let mut costs = self.observations();

                for cost in &mut costs {
                    *cost = -*cost;
                }

                costs
            }
            Self::UdpEcho {
                replies_per_s,
                mean_rtt_us,
                loss_percent,
                ..
            } => {
                vec![replies_per_s, -mean_rtt_us, 100. - loss_percent]
            }
            Self::UdpFlow {
                delivered_per_s,
                loss_percent,
                complete_bursts_percent,
                ..
            } => {
                let mut inputs = vec![delivered_per_s, 100. - loss_percent];
                inputs.extend(complete_bursts_percent);
                inputs
            }
            Self::Send {
                delivered_mib_per_s,
                cpu_ms_per_gib,
                ..
            } => {
                vec![delivered_mib_per_s, -cpu_ms_per_gib]
            }
        }
    }

    fn observations(&self) -> Vec<f64> {
        match *self {
            Self::Send {
                delivered_mib_per_s,
                cpu_ms_per_gib,
                elapsed_ms,
                operations,
            } => {
                vec![
                    delivered_mib_per_s,
                    cpu_ms_per_gib,
                    elapsed_ms,
                    operations as f64,
                ]
            }
            Self::UdpFlow {
                sent_per_s,
                delivered_per_s,
                delivered_bytes_per_s,
                loss_percent,
                complete_bursts_percent,
            } => {
                let mut values = vec![
                    sent_per_s,
                    delivered_per_s,
                    delivered_bytes_per_s / MIB,
                    loss_percent,
                ];

                values.extend(complete_bursts_percent);
                values
            }
            Self::UdpEcho {
                replies_per_s,
                payload_bytes_per_s_each_way,
                mean_rtt_us,
                loss_percent,
            } => {
                vec![
                    replies_per_s,
                    payload_bytes_per_s_each_way / MIB,
                    mean_rtt_us,
                    loss_percent,
                ]
            }
            Self::Idle {
                idle_cpu_percent,
                rss_kib,
                mean_wake_us,
                p99_wake_us,
                ..
            } => {
                vec![
                    idle_cpu_percent,
                    rss_kib as f64 / 1024.,
                    mean_wake_us,
                    p99_wake_us,
                ]
            }
            Self::Exchange {
                requests_per_s,
                payload_bytes_per_s_each_way,
                mean_rtt_us,
                max_rtt_us,
                p50_rtt_us,
                p95_rtt_us,
                p99_rtt_us,
                p999_rtt_us,
            } => vec![
                requests_per_s,
                payload_bytes_per_s_each_way / MIB,
                mean_rtt_us,
                max_rtt_us,
                p50_rtt_us,
                p95_rtt_us,
                p99_rtt_us,
                p999_rtt_us,
            ],
            Self::HalfClose {
                connections_per_s,
                response_bytes_per_s,
                mean_ttfb_us,
                mean_cycle_us,
                ..
            } => {
                vec![
                    connections_per_s,
                    response_bytes_per_s / MIB,
                    mean_ttfb_us,
                    mean_cycle_us,
                ]
            }
            Self::Churn {
                connections_per_s,
                mean_connect_us,
                mean_cycle_us,
                max_cycle_us,
                ..
            } => {
                vec![
                    connections_per_s,
                    mean_connect_us,
                    mean_cycle_us,
                    max_cycle_us,
                ]
            }
            Self::Stream {
                upload_bytes_per_s,
                download_bytes_per_s,
                elapsed_s,
            } => vec![
                upload_bytes_per_s / MIB,
                download_bytes_per_s / MIB,
                (upload_bytes_per_s + download_bytes_per_s) / MIB,
                elapsed_s * 1000.,
            ],
        }
    }
}

////////////////////////////////////////////////////////////////////////////////

#[cfg(test)]
mod tests {
    use std::net::SocketAddr;

    use common::proto::{
        Burst, ChurnLoad, Metrics, Plan, Reports, Runtime, UdpFlow, UdpFlowServer, WorkerReport,
        Workload,
    };
    use serde_json::json;
    use test_case::test_case;

    use super::{MetricExt, churn, metrics, send};

    fn load(response_bytes: Option<usize>, is_abrupt: bool) -> ChurnLoad {
        ChurnLoad {
            warmup_ms: 10,
            address: SocketAddr::from(([127, 0, 0, 1], 9000)),
            connections: 1,
            cycles_per_client: 3,
            is_abrupt,
            payload_bytes: 8,
            response_bytes,
        }
    }

    fn abrupt_reports() -> Reports {
        Reports {
            server: WorkerReport(json!({"accepted": 5, "resets": 5})),
            loadgen: WorkerReport(json!({
                "completed_connections": 3, "warmup_connections": 2,
                "connections_per_s": 6., "mean_connect_us": 1.,
                "mean_cycle_us": 2., "max_cycle_us": 3.
            })),
            upstream: None,
        }
    }

    #[test]
    fn abrupt_excludes_warmup_without_changing_reports() {
        let reports = abrupt_reports();
        let raw = serde_json::to_value(&reports).expect("serialize reports");
        let result = churn(&load(None, true), &reports).expect("matching abrupt counts");
        assert_eq!(result.score_inputs(), [6., -1., -2.]);

        assert_eq!(
            serde_json::to_value(&reports).expect("serialize reports"),
            raw
        );
    }

    #[test_case("accepted", 1)]
    #[test_case("accepted", 4)]
    #[test_case("resets", 1)]
    #[test_case("resets", 6)]
    fn rejects_invalid_abrupt_totals(field: &str, count: u64) {
        let mut reports = abrupt_reports();
        reports.server.0[field] = json!(count);
        assert!(churn(&load(None, true), &reports).is_err());
    }

    #[test]
    fn rejects_churn_metrics_for_half_close() {
        assert!(churn(&load(Some(8), false), &abrupt_reports()).is_err());
    }

    #[test]
    fn half_close_excludes_warmup_on_both_services() {
        let load = load(Some(8), false);

        let mut reports = Reports {
            server: WorkerReport(json!({"accepted": 5})),
            upstream: Some(WorkerReport(json!({"accepted": 5}))),
            loadgen: WorkerReport(json!({
                "completed_connections": 3, "warmup_connections": 2,
                "errors": 0, "incomplete_responses": 0, "connections_per_s": 6.,
                "response_bytes_per_s": 48., "mean_ttfb_us": 2., "mean_cycle_us": 3.
            })),
        };

        churn(&load, &reports).expect("matching proxy counts");
        reports.upstream = Some(WorkerReport(json!({"accepted": 3})));
        assert!(churn(&load, &reports).is_err());
    }

    #[test_case(true)]
    #[test_case(false)]
    fn udp_flow_uses_plan_direction_and_slower_duration(is_sender: bool) {
        let flow = UdpFlow {
            streams: 1,
            rate_pps: 0,
            warmup_ms: 0,
            local: SocketAddr::from(([127, 0, 0, 1], 9000)),
            peer: SocketAddr::from(([127, 0, 0, 2], 9000)),
            payload_bytes: 1024,
            datagrams: 8,
            tag: 1,
            is_sender,
            burst: Some(Burst {
                size: 4,
                gap_us: 10,
            }),
        };

        let plan = Plan {
            run: 0,
            scenario: "udp_burst".into(),
            loadgen_threads: 1,
            upstream_threads: None,
            workload: Workload::UdpFlow {
                server: UdpFlowServer {
                    runtime: Runtime::Arctic,
                    flow,
                },
                loadgen: UdpFlow {
                    local: flow.peer,
                    peer: flow.local,
                    is_sender: !is_sender,
                    ..flow
                },
                drain_ms: 10,
            },
        };

        let sender = WorkerReport(json!({"sent": 8, "send_s": 1.}));

        let receiver = WorkerReport(
            json!({"received": 6, "receive_s": 2., "bursts": 2, "complete_bursts": 1}),
        );

        let (server, loadgen) = if is_sender {
            (sender, receiver)
        } else {
            (receiver, sender)
        };

        let reports = Reports {
            server,
            loadgen,
            upstream: None,
        };

        let result = metrics(&plan, &reports).expect("valid UDP flow");
        assert_eq!(result.observations(), [8., 3., 3. / 1024., 25., 50.]);
        assert_eq!(result.score_inputs(), [3., 75., 50.]);
    }

    #[test]
    fn send_checks_bytes_and_normalizes_cpu_time() {
        let sender = json!({"sent_bytes": 1048576, "cpu_s": 0.125, "operations": 16});
        let receiver = json!({"received_bytes": 1048576, "elapsed_s": 0.5});
        let result = send(&sender, &receiver).expect("matching byte counts");
        assert_eq!(result.observations(), [2., 128000., 500., 16.]);
        assert_eq!(result.score_inputs(), [2., -128000.]);
        assert!(send(&sender, &json!({"received_bytes": 1, "elapsed_s": 0.5})).is_err());
    }

    #[test]
    fn exchange_displays_all_percentiles_but_scores_only_median_and_p99_latency() {
        let result = Metrics::Exchange {
            requests_per_s: 10.,
            payload_bytes_per_s_each_way: 1_048_576.,
            mean_rtt_us: 3.,
            max_rtt_us: 9.,
            p50_rtt_us: 2.,
            p95_rtt_us: 4.,
            p99_rtt_us: 6.,
            p999_rtt_us: 8.,
        };

        assert_eq!(result.observations(), [10., 1., 3., 9., 2., 4., 6., 8.]);
        assert_eq!(result.score_inputs(), [10., -2., -6.]);
    }
}
