mod scaling;
mod stats;
#[path = "../../benches/support/bench_report/summary.rs"]
mod summary;

use std::collections::BTreeMap;
use std::fs;
use std::path::Path;

use anyhow::{Context, Result};
use net_benches::{BufferMode, ProxyProfile, Runtime, SendMode};
use plotters::prelude::*;
use serde::{Deserialize, Serialize};
use serde_json::{Value, json};
use tinytemplate::TinyTemplate;

use crate::environment::{Environment, fields, socket_settings};
use crate::scenario::{Config, Feature, Plan, Scenario};

use self::stats::Series;
use self::summary::Summary;

#[derive(Debug, Deserialize, Serialize)]
#[serde(untagged)]
pub enum Metrics {
    Send {
        delivered_mib_per_s: f64,
        cpu_ms_per_gib: f64,
        elapsed_ms: f64,
        operations: u64,
    },
    UdpFlow {
        sent_per_s: f64,
        delivered_per_s: f64,
        delivered_bytes_per_s: f64,
        loss_percent: f64,
        #[serde(skip_serializing_if = "Option::is_none")]
        complete_bursts_percent: Option<f64>,
    },
    UdpEcho {
        replies_per_s: f64,
        payload_bytes_per_s_each_way: f64,
        mean_rtt_us: f64,
        loss_percent: f64,
    },
    Idle {
        verified_connections: u64,
        mean_wake_us: f64,
        p99_wake_us: f64,
        #[serde(skip)]
        idle_cpu_percent: f64,
        #[serde(skip)]
        rss_kib: u64,
    },
    Exchange {
        requests_per_s: f64,
        payload_bytes_per_s_each_way: f64,
        mean_rtt_us: f64,
        max_rtt_us: f64,
        p50_rtt_us: f64,
        p95_rtt_us: f64,
        p99_rtt_us: f64,
        p999_rtt_us: f64,
    },
    HalfClose {
        completed_connections: u64,
        errors: u64,
        incomplete_responses: u64,
        connections_per_s: f64,
        response_bytes_per_s: f64,
        mean_ttfb_us: f64,
        mean_cycle_us: f64,
    },
    Churn {
        completed_connections: u64,
        connections_per_s: f64,
        mean_connect_us: f64,
        mean_cycle_us: f64,
        max_cycle_us: f64,
    },
    Stream {
        upload_bytes_per_s: f64,
        download_bytes_per_s: f64,
        elapsed_s: f64,
    },
}

pub fn udp_flow(
    reports: &Value,
    expected: u32,
    size: usize,
    bursts: Option<u32>,
) -> Result<Metrics> {
    let sender = &reports[0]["metrics"];
    let receiver = &reports[1]["metrics"];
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

    anyhow::ensure!(
        sent == u64::from(expected) && send_s > 0.,
        "incomplete UDP send"
    );

    anyhow::ensure!(
        received > 0 && received <= sent,
        "invalid UDP delivery count {received}/{sent}"
    );

    let complete_bursts_percent = if let Some(count) = bursts {
        let complete = receiver["complete_bursts"]
            .as_u64()
            .context("missing complete burst count")?;

        let count = u64::from(count);

        anyhow::ensure!(
            count > 0 && receiver["bursts"] == count && complete <= count,
            "invalid UDP burst count"
        );

        Some(complete as f64 * 100. / count as f64)
    } else {
        None
    };

    // Compare local durations, never timestamps from different machines.
    let delivered_per_s = received as f64 / send_s.max(receive_s);

    Ok(Metrics::UdpFlow {
        complete_bursts_percent,
        sent_per_s: sent as f64 / send_s,
        delivered_per_s,
        delivered_bytes_per_s: delivered_per_s * size as f64,
        loss_percent: (sent - received) as f64 * 100. / sent as f64,
    })
}

pub fn validate_buffers(reports: &Value, size: usize) -> Result<()> {
    let requests = reports[0]["metrics"]["requests"]
        .as_u64()
        .context("missing request count")?;

    let server = &reports[1]["metrics"];

    let bytes = requests
        .checked_mul(size as u64)
        .context("byte count overflow")?;

    anyhow::ensure!(server["received_bytes"] == bytes, "incomplete TCP echo");

    Ok(())
}

impl Metrics {
    pub fn read(reports: &Value, scenario: &Scenario) -> Result<Self> {
        let rows = reports.as_array().context("missing worker reports")?;

        let driver = rows
            .iter()
            .find(|r| r["role"] == "loadgen")
            .context("missing loadgen report")?;

        if matches!(scenario, Scenario::SendZc(_)) {
            let server = rows
                .iter()
                .find(|r| r["role"] == "server")
                .context("missing sender report")?;

            let sender = &server["metrics"];
            let receiver = &driver["metrics"];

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

            anyhow::ensure!(
                bytes > 0 && sender["sent_bytes"] == bytes,
                "TCP byte count mismatch"
            );

            anyhow::ensure!(
                elapsed > 0. && cpu >= 0. && operations > 0,
                "invalid send metrics"
            );

            let mib = bytes as f64 / 1048576.;

            return Ok(Self::Send {
                delivered_mib_per_s: mib / elapsed,
                cpu_ms_per_gib: cpu * 1024000. / mib,
                elapsed_ms: elapsed * 1000.,
                operations,
            });
        }

        let mut metrics = Self::deserialize(&driver["metrics"])?;

        if matches!(scenario, Scenario::Abrupt(_)) {
            let Self::Churn {
                completed_connections,
                ..
            } = metrics
            else {
                anyhow::bail!("missing abrupt connection metrics");
            };

            let resets = rows
                .iter()
                .find(|r| r["role"] == "server")
                .and_then(|r| r["metrics"]["resets"].as_u64())
                .context("missing TCP reset count")?;

            anyhow::ensure!(
                resets == completed_connections,
                "server observed {resets} resets but loadgen completed {completed_connections} cycles"
            );
        }

        if let Self::Idle {
            verified_connections,
            idle_cpu_percent,
            rss_kib,
            ..
        } = &mut metrics
        {
            let server = rows
                .iter()
                .find(|r| r["role"] == "server")
                .context("missing idle server report")?;

            let sample = &server["metrics"];

            anyhow::ensure!(
                sample["accepted"] == *verified_connections,
                "idle connection count mismatch"
            );

            *idle_cpu_percent = sample["idle_cpu_percent"]
                .as_f64()
                .context("missing idle CPU time")?;

            *rss_kib = sample["rss_kib"].as_u64().context("missing idle RSS")?;
        }

        if let Self::HalfClose {
            errors,
            incomplete_responses,
            ..
        } = metrics
        {
            anyhow::ensure!(
                errors == 0 && incomplete_responses == 0,
                "{errors} half-close errors, {incomplete_responses} incomplete responses"
            );
        }

        if let Self::Churn {
            completed_connections,
            ..
        }
        | Self::HalfClose {
            completed_connections,
            ..
        } = metrics
        {
            let services = rows.iter().filter(|r| r["role"] != "loadgen");
            anyhow::ensure!(
                rows.iter().any(|r| r["role"] == "server"),
                "missing server report"
            );

            for service in services {
                let role = &service["role"];

                let accepted = service["metrics"]["accepted"]
                    .as_u64()
                    .context("missing connection count")?;

                anyhow::ensure!(
                    accepted == completed_connections,
                    "{role} accepted {accepted} connections but loadgen completed {completed_connections}"
                );
            }
        }

        Ok(metrics)
    }

    // Score each rate once, regardless of how many units the charts display.
    fn score_inputs(&self) -> Vec<f64> {
        match *self {
            Self::Exchange {
                requests_per_s,
                p50_rtt_us,
                p99_rtt_us,
                ..
            } => vec![requests_per_s, -p50_rtt_us, -p99_rtt_us],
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
            Self::Idle { .. } => self.values().map(|cost| -cost).to_vec(),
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
        let mut values = self.values().to_vec();

        if let Self::UdpFlow {
            complete_bursts_percent,
            ..
        } = self
        {
            values.extend(complete_bursts_percent);
        }

        if let Self::Exchange {
            p50_rtt_us,
            p95_rtt_us,
            p99_rtt_us,
            p999_rtt_us,
            ..
        } = *self
        {
            values.extend([p50_rtt_us, p95_rtt_us, p99_rtt_us, p999_rtt_us]);
        }

        values
    }

    fn values(&self) -> [f64; 4] {
        const MIB: f64 = 1048576.;

        match *self {
            Self::Send {
                delivered_mib_per_s,
                cpu_ms_per_gib,
                elapsed_ms,
                operations,
            } => [
                delivered_mib_per_s,
                cpu_ms_per_gib,
                elapsed_ms,
                operations as f64,
            ],
            Self::UdpFlow {
                sent_per_s,
                delivered_per_s,
                delivered_bytes_per_s,
                loss_percent,
                ..
            } => [
                sent_per_s,
                delivered_per_s,
                delivered_bytes_per_s / MIB,
                loss_percent,
            ],
            Self::UdpEcho {
                replies_per_s,
                payload_bytes_per_s_each_way,
                mean_rtt_us,
                loss_percent,
            } => [
                replies_per_s,
                payload_bytes_per_s_each_way / MIB,
                mean_rtt_us,
                loss_percent,
            ],
            Self::Idle {
                idle_cpu_percent,
                rss_kib,
                mean_wake_us,
                p99_wake_us,
                ..
            } => [
                idle_cpu_percent,
                rss_kib as f64 / 1024.,
                mean_wake_us,
                p99_wake_us,
            ],
            Self::Exchange {
                requests_per_s,
                payload_bytes_per_s_each_way,
                mean_rtt_us,
                max_rtt_us,
                ..
            } => [
                requests_per_s,
                payload_bytes_per_s_each_way / MIB,
                mean_rtt_us,
                max_rtt_us,
            ],
            Self::HalfClose {
                connections_per_s,
                response_bytes_per_s,
                mean_ttfb_us,
                mean_cycle_us,
                ..
            } => [
                connections_per_s,
                response_bytes_per_s / MIB,
                mean_ttfb_us,
                mean_cycle_us,
            ],
            Self::Churn {
                connections_per_s,
                mean_connect_us,
                mean_cycle_us,
                max_cycle_us,
                ..
            } => [
                connections_per_s,
                mean_connect_us,
                mean_cycle_us,
                max_cycle_us,
            ],
            Self::Stream {
                upload_bytes_per_s,
                download_bytes_per_s,
                elapsed_s,
            } => [
                upload_bytes_per_s / MIB,
                download_bytes_per_s / MIB,
                (upload_bytes_per_s + download_bytes_per_s) / MIB,
                elapsed_s * 1000.,
            ],
        }
    }
}

#[derive(Debug)]
pub struct Measurement {
    pub file: String,
    pub result: Result<Metrics, String>,
    pub samples: Vec<Value>,
    pub counters: Option<Value>,
}

pub fn socket_samples(reports: &Value) -> Vec<Value> {
    let mut samples = Vec::new();

    for worker in reports.as_array().into_iter().flatten() {
        let Some(socket) = worker["metrics"]["socket"].as_object() else {
            continue;
        };

        let options = socket
            .iter()
            .filter(|(name, _)| *name != "sample")
            .map(|(name, value)| {
                let text = match value {
                    Value::String(s) => s.clone(),
                    Value::Null => "unavailable".to_owned(),
                    _ => value.to_string(),
                };

                format!("{name}={text}")
            })
            .collect::<Vec<_>>()
            .join(", ");

        samples.push(json!({
            "role": worker["role"], "kind": socket.get("sample"), "options": options,
        }));
    }

    samples
}

fn color(runtime: Runtime) -> RGBColor {
    match runtime {
        Runtime::Arctic => RGBColor(0, 124, 133),
        Runtime::Tokio => RGBColor(101, 83, 181),
        Runtime::TokioUring => RGBColor(191, 138, 15),
        Runtime::Compio => RGBColor(210, 83, 24),
        Runtime::Glommio => RGBColor(186, 53, 117),
        Runtime::Monoio => RGBColor(49, 148, 215),
        Runtime::Smol => RGBColor(95, 112, 130),
    }
}

fn format_metric(value: f64) -> String {
    if value > 0. && value < 0.01 {
        format!("{value:.5}")
    } else {
        format!("{value:.2}")
    }
}

fn series(plan: &Plan<'_>) -> Result<String> {
    if let Some(mode) = plan.feature {
        return Ok(mode.name().into());
    }

    let name = serde_json::to_value(plan.runtime)?;
    Ok(name.as_str().context("invalid runtime name")?.to_owned())
}

fn chart(rows: &[(&Plan<'_>, &Series<'_>)], column: usize) -> Result<String> {
    let value = |row: &Series<'_>| row.stats.get(column).copied();

    let max = rows
        .iter()
        .filter_map(|(_, row)| value(row).map(|stats| stats.q3))
        .fold(0., f64::max);

    let mut svg = String::new();

    {
        let size = (470, rows.len() as u32 * 32 + 8);
        let area = SVGBackend::with_string(&mut svg, size).into_drawing_area();
        let text = TextStyle::from(("sans-serif", 14).into_font()).color(&RGBColor(38, 56, 76));

        for (index, (plan, row)) in rows.iter().enumerate() {
            let y = 8 + index as i32 * 32;
            let name = series(plan)?;
            area.draw_text(&name, &text, (4, y + 3))?;

            let fill = match plan.feature {
                Some(
                    Feature::Send(SendMode::Send)
                    | Feature::Recv
                    | Feature::Buffer(BufferMode::Plain | BufferMode::PlainReadWrite),
                ) => RGBColor(95, 112, 130),

                _ => color(plan.runtime),
            };

            if let Some(stats) = value(row) {
                let x = |n: f64| 100 + (260. * n / max.max(f64::EPSILON)).round() as i32;
                let bar = Rectangle::new([(100, y), (x(stats.median), y + 20)], fill.filled());
                area.draw(&bar)?;

                if row.successes > 1 {
                    let left = x(stats.q1);
                    let right = x(stats.q3);
                    let style = BLACK.stroke_width(2);
                    area.draw(&PathElement::new([(left, y + 10), (right, y + 10)], style))?;

                    for edge in [left, right] {
                        area.draw(&PathElement::new([(edge, y + 6), (edge, y + 14)], style))?;
                    }
                }

                area.draw_text(
                    &format_metric(stats.median),
                    &text,
                    (x(stats.q3) + 8, y + 3),
                )?;
            } else {
                area.draw_text("Failed", &text, (108, y + 3))?;
            }
        }

        area.present()?;
    }

    Ok(svg)
}

pub fn write(
    dir: &Path,
    config: &Config,
    plans: &[Plan<'_>],
    results: &[Vec<Measurement>],
    environment: &Environment,
) -> Result<()> {
    // Feature scenarios are appended after the runtime suite by the planner.
    let split = plans.partition_point(|plan| plan.feature.is_none());

    let pages = [
        ("index.html", 0..split),
        ("io-uring.html", split..plans.len()),
    ];

    for (file, range) in pages {
        if range.is_empty() {
            continue;
        }

        let (page, statistics) =
            render(config, &plans[range.clone()], &results[range], environment)?;
        let path = dir.join(file);
        fs::write(
            path.with_extension("stats.json"),
            serde_json::to_vec_pretty(&statistics)?,
        )?;
        fs::write(&path, page)?;
        eprintln!("HTML report: {}", path.display());
    }

    Ok(())
}

fn size_label(bytes: usize) -> String {
    if bytes == 0 {
        "No payload".to_owned()
    } else if bytes.is_multiple_of(1024) {
        format!("{} KiB", bytes / 1024)
    } else {
        format!("{bytes} B")
    }
}

fn render(
    config: &Config,
    plans: &[Plan<'_>],
    results: &[Vec<Measurement>],
    environment: &Environment,
) -> Result<(String, Vec<Value>)> {
    let is_feature = plans.first().is_some_and(|p| p.feature.is_some());
    let series_data: Vec<_> = results.iter().map(|rows| Series::new(rows)).collect();
    let rows: Vec<_> = plans.iter().zip(&series_data).collect();
    let groups = rows.chunk_by(|(a, _), (b, _)| a.same_group(b));
    let mut statistics = Vec::new();

    let mut sections = Vec::new();
    let mut summary = (!is_feature).then(|| {
        let mut table = Summary::default();
        table.use_ratios = true;
        table
    });

    let exchange_titles = [
        "Requests/s ↑",
        "MiB/s per direction ↑",
        "Mean RTT (µs) ↓",
        "Max RTT (µs) ↓",
    ];

    for group in groups {
        let (plan, _) = group[0];
        let scenario = &config.runs[plan.run];
        let settings = scenario.settings(plan)?;

        let name = match scenario {
            Scenario::SendZc(_) => "TCP send vs send_zc",
            Scenario::ProvidedBuffers(_) => "TCP receive buffers",
            Scenario::FixedBuffers(_) => "TCP fixed buffers",
            Scenario::TcpMulti(_) => "TCP recv + send vs recv_multi + send",
            Scenario::UdpMulti(_) => "UDP recv + send vs recv_multi + send",
            Scenario::UdpEcho(_) => "UDP echo",
            Scenario::UdpSend(_) => "UDP send",
            Scenario::UdpReceive(_) => "UDP receive",
            Scenario::UdpBurst(_) => "UDP burst",
            Scenario::Echo(_) => "TCP echo",
            Scenario::Streaming(_) => "TCP streaming",
            Scenario::Proxy(_) => "TCP proxy",
            Scenario::ConnectionChurn(_) => "TCP connection churn",
            Scenario::HalfClose(_) => "TCP half-close",
            Scenario::Idle(_) => "TCP idle",
            Scenario::Abrupt(_) => "TCP abrupt connections",
        };

        let is_abrupt = matches!(scenario, Scenario::Abrupt(_));
        let is_send = matches!(scenario, Scenario::SendZc(_));
        let is_fixed = matches!(scenario, Scenario::FixedBuffers(_));
        let is_buffers = is_fixed || matches!(scenario, Scenario::ProvidedBuffers(_));
        let is_churn = is_abrupt || matches!(scenario, Scenario::ConnectionChurn(_));
        let is_streaming_echo = matches!(scenario, Scenario::Streaming(_) | Scenario::TcpMulti(_));

        let is_streaming =
            is_streaming_echo || plan.profile.is_some_and(ProxyProfile::is_streaming);

        let is_slow = matches!(
            plan.profile,
            Some(ProxyProfile::SlowClient | ProxyProfile::SlowUpstream)
        );

        let is_udp = matches!(scenario, Scenario::UdpEcho(_) | Scenario::UdpMulti(_));

        let flow = match scenario {
            Scenario::UdpSend(_) => Some("server → loadgen"),
            Scenario::UdpReceive(_) | Scenario::UdpBurst(_) => Some("loadgen → server"),
            _ => None,
        };

        let bursts = scenario.udp_flow().and_then(|spec| spec.bursts());

        let titles = if is_send {
            [
                "Delivered MiB/s ↑",
                "Sender CPU ms/GiB ↓",
                "Elapsed (ms)",
                "Send operations",
            ]
        } else if flow.is_some() {
            ["Sent/s", "Delivered/s ↑", "Delivered MiB/s ↑", "Loss (%) ↓"]
        } else if is_udp {
            [
                "Replies/s ↑",
                "MiB/s per direction ↑",
                "Mean RTT (µs) ↓",
                "Loss (%) ↓",
            ]
        } else if plan.idle_ms.is_some() {
            [
                "Idle CPU (%) ↓",
                "Server RSS (MiB) ↓",
                "Mean wake RTT (µs) ↓",
                "P99 wake RTT (µs) ↓",
            ]
        } else if plan.half_close.is_some() {
            [
                "Connections/s ↑",
                "Response MiB/s ↑",
                "Mean TTFB (µs) ↓",
                "Mean cycle (µs) ↓",
            ]
        } else if is_churn {
            [
                if is_abrupt {
                    "Resets/s ↑"
                } else {
                    "Connections/s ↑"
                },
                "Mean connect (µs) ↓",
                "Mean cycle (µs) ↓",
                "Max cycle (µs) ↓",
            ]
        } else if is_streaming {
            [
                "Upload MiB/s ↑",
                "Download MiB/s ↑",
                "Total MiB/s ↑",
                "Elapsed (ms) ↓",
            ]
        } else {
            exchange_titles
        };

        let is_exchange = titles == exchange_titles;
        let mut titles = titles.to_vec();

        if is_exchange {
            titles.extend([
                "P50 RTT (µs) ↓",
                "P95 RTT (µs) ↓",
                "P99 RTT (µs) ↓",
                "P99.9 RTT (µs) ↓",
            ]);
        }

        if bursts.is_some() {
            titles.push("Complete bursts (%) ↑");
        }

        let mut plots = Vec::new();
        let mut data = Vec::new();

        let chart_titles = if is_send { &titles[..2] } else { &titles[..] };

        for (i, title) in chart_titles.iter().enumerate() {
            plots.push(json!({"title": title, "svg": chart(group, i)?}));
        }

        let mut metrics = BTreeMap::new();

        for (plan, row) in group {
            let runtime = series(plan)?;

            if summary.is_some() {
                metrics.insert(runtime.clone(), row.scores());
            }

            let first = row.attempts.first().context("missing measurement")?;

            let sample = row
                .attempts
                .iter()
                .find(|a| a.result.is_ok())
                .unwrap_or(first);

            let attempts: Vec<_> = row.attempts.iter().enumerate().map(|(i, attempt)| {
                json!({"number": i + 1, "file": attempt.file, "error": attempt.result.as_ref().err()})
            }).collect();

            let distributions: BTreeMap<_, _> = titles.iter().zip(&row.stats).collect();

            statistics.push(json!({
                "warmup_ms": config.warmup_ms(),
                "scenario": settings, "profile": plan.profile, "payload_bytes": plan.payload_bytes,
                "concurrency": plan.concurrency,
                "runtime": plan.runtime, "series": runtime, "attempts": attempts,
                "successful": row.successes, "metrics": distributions,
            }));

            data.push(json!({
                "runtime": runtime,
                "version": environment.runtime_version(plan.runtime).unwrap_or("—"),
                "samples": sample.samples, "counters": row.counters(),
                "file": first.file, "attempts": attempts, "successful": row.successes,
                "values": row.cells(), "incomplete": !row.is_complete(),
                "error": if row.successes == 0 { first.result.as_ref().err() } else { None },
            }));
        }

        let bytes = plan.payload_bytes;

        let mut size = match plan.half_close {
            Some(spec) => format!(
                "{} request → {} response",
                size_label(bytes),
                size_label(spec.response_bytes)
            ),
            None if plan.idle_ms.is_some() => {
                format!("{} connections", plan.concurrency)
            }
            None => size_label(bytes),
        };

        if flow.is_some() {
            let rate = match plan.rate_pps {
                0 => "unlimited".to_owned(),
                rate => format!("target {rate} packets/s"),
            };

            size = format!("{size} · streams: {} · {rate}", plan.concurrency);
        } else if plan.idle_ms.is_none() {
            size = format!("{size} · concurrency {}", plan.concurrency);
        }

        let profile = serde_json::to_value(plan.profile)?;

        let id = summary.as_mut().map(|summary| {
            let suffix = profile
                .as_str()
                .map(|p| format!(" / {p}"))
                .unwrap_or_default();

            let title = format!("{} · {name}{suffix} · {size}", plan.run + 1);
            if is_exchange {
                summary.add_weighted(title, metrics, &[0.5, 0.2, 0.3])
            } else {
                let width = metrics.values().map(Vec::len).max().unwrap_or_default();
                summary.add(title, metrics, width.max(1))
            }
        });

        let mut changes = Vec::new();

        if let [(base, a), (candidate, b)] = group
            && let (Some(base), Some(candidate)) = (base.feature, candidate.feature)
            && a.is_complete()
            && b.is_complete()
        {
            changes.push(format!("{} relative to {}", candidate.name(), base.name()));

            for (i, metric) in chart_titles.iter().enumerate() {
                let baseline = a.stats[i].median;

                if baseline > 0. {
                    let delta = 100. * (b.stats[i].median / baseline - 1.);
                    changes.push(format!("{metric} {delta:+.2}%"));
                }
            }
        }

        sections.push(json!({
            "changes": changes.join(" · "), "send": is_send, "buffers": is_buffers, "multi": is_feature && !is_send && !is_buffers,
            "fixed": is_fixed, "receive_counters": is_feature && !is_send,
            "id": id, "number": plan.run + 1, "run": settings, "size": size,
            "profile": plan.profile, "streaming": is_streaming, "slow": is_slow,
            "name": name, "churn": is_churn || plan.half_close.is_some(),
            "idle_ms": plan.idle_ms, "abrupt": is_abrupt, "udp": is_udp, "flow": flow, "bursts": bursts,
            "cycles": plan.driver.params["cycles_per_client"], "half_close": plan.half_close.is_some(),
            "settings": fields(&socket_settings(plan, scenario)),
            "protocol": if scenario.is_udp() { "UDP" } else { "TCP" },
            "plots": plots, "rows": data, "titles": titles, "columns": titles.len(),
        }));
    }

    let mut template = TinyTemplate::new();
    template.add_template("summary", summary::TEMPLATE)?;
    template.add_template("index", include_str!("index.html.tt"))?;

    let summary = summary.map(|table| {
        table.context("Only complete series are scored. TCP request/response uses requests/s (50%), P50 RTT (20%) and P99 RTT (30%). Other scenarios use equal weights. UDP echo uses replies/s, mean RTT and delivery percentage. Streaming uses total throughput. Connection tests use connection or reset rate, mean cycle time and mean connect time or TTFB. Idle uses all four metrics. UDP also scores delivery percentage (100 minus loss), with delivered packets/s for one-way traffic and complete burst percentage for bursts. Maximum latency and duplicate units are diagnostic only.")
    });

    let has_udp = plans.iter().any(|p| config.runs[p.run].is_udp());
    let has_tcp = plans.iter().any(|p| !config.runs[p.run].is_udp());

    let scaling = scaling::charts(config, plans, &series_data)?;

    let context = json!({
        "scaling": scaling,
        "loadgen_threads": config.loadgen_threads(),
        "warmup_ms": config.warmup_ms(),
        "feature": is_feature, "repetitions": config.repetitions(), "repeated": config.repetitions() > 1,
        "environment": environment.html(is_feature, has_tcp, has_udp), "sections": sections, "css": include_str!("style.css"),
        "summary_css": summary::CSS,
        "summary": summary,
    });

    Ok((template.render("index", &context)?, statistics))
}

////////////////////////////////////////////////////////////////////////////////

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn echo_scores_request_rate_and_rtt_percentiles() {
        let echo = Metrics::Exchange {
            requests_per_s: 4500.,
            payload_bytes_per_s_each_way: 4500. * 4096.,
            mean_rtt_us: 1600.,
            max_rtt_us: 15000.,
            p50_rtt_us: 1500.,
            p95_rtt_us: 2000.,
            p99_rtt_us: 2500.,
            p999_rtt_us: 4000.,
        };

        assert_eq!(echo.score_inputs(), [4500., -1500., -2500.]);
    }

    #[test]
    fn udp_rates_distinguish_sent_and_delivered_packets() -> Result<()> {
        let reports = json!([
            {"metrics": {"sent": 100, "send_s": 1.}},
            {"metrics": {"received": 80, "receive_s": 2., "duplicates": 5}}
        ]);

        let metrics = udp_flow(&reports, 100, 1024, None)?;
        assert_eq!(metrics.score_inputs(), [40., 80.]);
        let rates = metrics.values();
        assert_eq!(rates, [100., 40., 40. / 1024., 20.]);
        Ok(())
    }

    #[test]
    fn udp_scaling_separates_target_rate_and_stream_count() -> Result<()> {
        let config: Config = toml::from_str(
            r#"
            [machines.loadgen]
            ssh = "client"
            ip = "127.0.0.1"
            [machines.server]
            ssh = "server"
            ip = "127.0.0.2"
            [scenarios.udp_receive]
            port = 9000
            datagrams = 1000
            drain_ms = 10
            streams = [4, 1]
            rates_pps = [10000, 1000, 0]
            payload_bytes = 512
            runtimes = ["arctic"]
        "#,
        )?;

        let plans = config.plans()?;

        let results: Vec<_> = plans
            .iter()
            .enumerate()
            .map(|(i, _)| {
                vec![Measurement {
                    file: format!("{i}.json"),
                    counters: None,
                    samples: Vec::new(),
                    result: Ok(Metrics::UdpFlow {
                        sent_per_s: 1000.,
                        delivered_per_s: 990.,
                        delivered_bytes_per_s: 990. * 512.,
                        loss_percent: 1.,
                        complete_bursts_percent: None,
                    }),
                }]
            })
            .collect();

        let (page, stats) = render(&config, &plans, &results, &Environment::default())?;
        assert_eq!(stats.len(), 6);
        assert_eq!(page.matches("median Delivered/s vs Streams").count(), 3);
        assert_eq!(page.matches("median Sent/s vs Target rate").count(), 2);
        assert_eq!(page.matches("median Loss (%) vs Target rate").count(), 2);
        assert_eq!(page.matches("unlimited · median").count(), 3);
        Ok(())
    }

    #[test]
    fn graceful_close_is_not_a_reset() -> Result<()> {
        let config: Config = toml::from_str(include_str!("../example.toml"))?;

        let scenario = config
            .runs
            .iter()
            .find(|s| matches!(s, Scenario::Abrupt(_)))
            .context("missing abrupt scenario")?;

        let reports = json!([
            {"role": "loadgen", "metrics": {
                "completed_connections": 2, "connections_per_s": 10.,
                "mean_connect_us": 1., "mean_cycle_us": 2., "max_cycle_us": 3.
            }},
            {"role": "server", "metrics": {"accepted": 2, "resets": 1}}
        ]);

        let error = Metrics::read(&reports, scenario).expect_err("one missing reset");
        assert!(error.to_string().contains("observed 1 resets"));
        Ok(())
    }

    #[test]
    fn failed_measurements_stay_in_their_run() -> Result<()> {
        let mut input: toml::Table = toml::from_str(include_str!("../example.toml"))?;

        for name in ["tcp_echo", "tcp_proxy"] {
            input["scenarios"][name]["runtimes"] = vec!["tokio"].into();
        }

        input["scenarios"]["tcp_streaming"]["enabled"] = false.into();
        input["scenarios"]["tcp_connection_churn"]["enabled"] = false.into();
        input["scenarios"]["tcp_half_close"]["enabled"] = false.into();
        input["scenarios"]["tcp_idle"]["enabled"] = false.into();
        input["scenarios"]["tcp_abrupt"]["enabled"] = false.into();
        input["scenarios"]["udp_echo"]["enabled"] = false.into();
        input["scenarios"]["udp_send"]["enabled"] = false.into();
        input["scenarios"]["udp_receive"]["enabled"] = false.into();
        input["scenarios"]["udp_burst"]["enabled"] = false.into();
        input["scenarios"]["tcp_echo"]["payload_bytes"] = 64.into();
        input["scenarios"]["tcp_echo"]["connections"] = vec![1, 32].into();
        input["scenarios"]["tcp_proxy"]["connections"] = 8.into();
        input["scenarios"]["tcp_proxy"]["profiles"] = vec!["small_packets"].into();
        let config: Config = input.try_into()?;
        let plans = config.plans()?;

        let results = [
            Measurement {
                file: "001.json".into(),
                counters: None,
                samples: Vec::new(),
                result: Err("<failed>".into()),
            },
            Measurement {
                file: "002.json".into(),
                counters: None,
                samples: Vec::new(),
                result: Err("<other failure>".into()),
            },
            Measurement {
                file: "003.json".into(),
                counters: None,
                samples: Vec::new(),
                result: Ok(Metrics::Exchange {
                    requests_per_s: 1234.,
                    payload_bytes_per_s_each_way: 1048576.,
                    mean_rtt_us: 8.,
                    max_rtt_us: 16.,
                    p50_rtt_us: 7.,
                    p95_rtt_us: 9.,
                    p99_rtt_us: 11.,
                    p999_rtt_us: 14.,
                }),
            },
        ];

        let results = results.map(|measurement| vec![measurement]);
        let (page, stats) = render(&config, &plans, &results, &Environment::default())?;
        assert_eq!(stats[0]["scenario"]["connections"], 1);
        assert_eq!(stats[1]["scenario"]["connections"], 32);
        assert_eq!(page.matches("TCP echo · 64 B · concurrency 1").count(), 2);
        assert_eq!(page.matches("TCP echo · 64 B · concurrency 32").count(), 2);
        assert_eq!(page.matches("<section id=\"scenario-").count(), 3);
        assert!(page.contains("href=\"#scenario-2\""));
        assert!(page.contains("&lt;failed&gt;"));
        assert!(page.contains("1234.00"));
        assert!(page.contains("TCP echo"));
        assert!(page.contains("TCP proxy / small_packets"));
        Ok(())
    }
}
