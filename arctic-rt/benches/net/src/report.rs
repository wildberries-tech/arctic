mod environment;
mod metrics;
mod runtime;
mod scaling;
mod stats;
mod variant;

use std::collections::BTreeMap;
use std::fs;
use std::fs::File;
use std::io::{BufWriter, Write};
use std::ops::Range;
use std::path::Path;
use std::result::Result as StdResult;

use anyhow::{Context, Result};
use arctic_rt_bench_support::report::plotters::prelude::*;
use arctic_rt_bench_support::report::summary::{self, Summary};
use arctic_rt_bench_support::report::tinytemplate::{self, TinyTemplate};
use common::proto::{Metrics, Plan, ProxyProfile, Reports, Runtime, Workload};
use serde::Serialize;
use serde_json::{Value, json};

pub(crate) use self::environment::Environment;
use self::environment::{socket_samples, socket_settings};
pub(crate) use self::metrics::metrics;
use self::variant::{Details, Variant};

#[derive(Debug, Serialize)]
pub struct Measurement {
    pub repetition: usize,
    pub execution_order: usize,
    pub started_unix_ms: u128,
    pub ssh_retries: usize,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub udp_tag: Option<u32>,
    pub reports: Option<Reports>,
    pub result: StdResult<Metrics, String>,
}

#[derive(Debug, Serialize)]
pub struct Series<'a> {
    pub plan: &'a Plan,
    pub measurements: Vec<Measurement>,
}

fn filename(number: usize, repetition: usize) -> String {
    if repetition == 1 {
        format!("{number:03}.json")
    } else {
        format!("{number:03}-r{repetition:02}.json")
    }
}

pub fn write_measurement(
    dir: &Path,
    number: usize,
    plan: &Plan,
    measurement: &Measurement,
    repetitions: usize,
    environment: &Environment,
) -> Result<Vec<u8>> {
    let file = filename(number, measurement.repetition);
    let path = dir.join(&file);
    let temporary = path.with_extension("json.tmp");
    let details = Details::new(plan);
    let context = environment.measurement(plan)?;

    let mut data = json!({
        "file": file,
        "plan": plan,
        "measurement": measurement,
        "context": context,
        "started_unix_ms": measurement.started_unix_ms,
        "repetition": measurement.repetition,
        "repetitions": repetitions,
        "execution_order": measurement.execution_order,
        "ssh_retries": measurement.ssh_retries,
        "loadgen_threads": plan.loadgen_threads,
        "upstream_threads": plan.upstream_threads,
        "warmup_ms": details.settings["warmup_ms"],
        "run_number": plan.run + 1,
        "scenario": plan.scenario,
        "run": details.settings,
        "concurrency": details.concurrency,
        "payload_bytes": details.payload_bytes,
        "runtime": details.runtime,
        "runtime_version": environment.runtime_version(details.runtime),
        "proxy_profile": details.profile,
        "driver_parameters": context["machines"]["loadgen"]["parameters"],
    });

    if let Some(operation) = details.feature {
        data["operation"] = json!(operation);
    }

    if let Workload::TcpSend(load) = &plan.workload {
        data["send_mode"] = json!(load.mode);
    }

    if let Some(reports) = &measurement.reports {
        data["reports"] = serde_json::to_value(reports)?;
    }

    match &measurement.result {
        Ok(metrics) => data["summary"] = serde_json::to_value(metrics)?,
        Err(message) => data["error"] = json!(message),
    }

    // The same newline-delimited record is published on disk and on stdout.
    let mut record = serde_json::to_vec(&data)?;
    record.push(b'\n');

    fs::write(&temporary, &record)
        .and_then(|()| fs::rename(&temporary, &path))
        .with_context(|| format!("writing measurement to {}", path.display()))?;

    Ok(record)
}

pub fn write(
    dir: &Path,
    series: &[Series<'_>],
    groups: &[Range<usize>],
    repetitions: usize,
    environment: &Environment,
) -> Result<()> {
    let mut output = BufWriter::new(File::create_new(dir.join("results.json"))?);
    serde_json::to_writer(&mut output, series)?;
    output.flush()?;

    let mut plans = Vec::with_capacity(series.len());

    for group in groups {
        for index in group.clone() {
            let item = series.get(index).context("missing benchmark series")?;
            let number = index + 1;

            plans.push(Variant::new(item, number, group.start, repetitions));
        }
    }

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

        let (page, statistics) = render(&plans[range], repetitions, environment)?;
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

fn series(plan: &Variant<'_>) -> Result<String> {
    if let Some(mode) = plan.feature {
        return Ok(mode.into());
    }

    let name = serde_json::to_value(plan.runtime)?;
    Ok(name.as_str().context("invalid runtime name")?.to_owned())
}

fn chart(rows: &[Variant<'_>], column: usize) -> Result<String> {
    let value = |plan: &Variant<'_>| plan.row.stats.get(column).copied();

    let max = rows
        .iter()
        .filter_map(|plan| value(plan).map(|stats| stats.q3))
        .fold(0., f64::max);

    let mut svg = String::new();

    {
        let size = (470, rows.len() as u32 * 32 + 8);
        let area = SVGBackend::with_string(&mut svg, size).into_drawing_area();
        let text = TextStyle::from(("sans-serif", 14).into_font()).color(&RGBColor(38, 56, 76));

        for (index, plan) in rows.iter().enumerate() {
            let y = 8 + index as i32 * 32;
            let name = series(plan)?;
            area.draw_text(&name, &text, (4, y + 3))?;

            let fill = match plan.feature {
                Some("send" | "recv" | "plain") => RGBColor(95, 112, 130),

                _ => color(plan.runtime),
            };

            if let Some(stats) = value(plan) {
                let x = |n: f64| 100 + (260. * n / max.max(f64::EPSILON)).round() as i32;
                let bar = Rectangle::new([(100, y), (x(stats.median), y + 20)], fill.filled());
                area.draw(&bar)?;

                if plan.row.successes > 1 {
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
                let label = if plan.row.attempts.is_empty() {
                    "Not run"
                } else {
                    "Failed"
                };

                area.draw_text(label, &text, (108, y + 3))?;
            }
        }

        area.present()?;
    }

    Ok(svg)
}

fn render(
    plans: &[Variant<'_>],
    repetitions: usize,
    environment: &Environment,
) -> Result<(String, Vec<Value>)> {
    let first_plan = plans.first().context("empty report page")?;
    let is_feature = first_plan.feature.is_some();
    let groups = plans.chunk_by(|a, b| a.group == b.group);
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
        let plan = group.first().context("empty comparison")?;
        let settings = &plan.settings;
        let name = plan.name;
        let workload = &plan.plan.workload;
        let is_abrupt = matches!(workload, Workload::TcpChurn {loadgen,..} if loadgen.is_abrupt);
        let is_send = matches!(workload, Workload::TcpSend(_));
        let is_fixed = plan.plan.scenario == "tcp_fixed_buffers";
        let is_buffers = matches!(workload, Workload::TcpBuffer { .. });
        let is_churn = matches!(workload, Workload::TcpChurn { .. });
        let is_streaming = plan.is_streaming;

        let is_slow = matches!(
            plan.profile,
            Some(ProxyProfile::SlowClient | ProxyProfile::SlowUpstream)
        );

        let is_udp = matches!(
            workload,
            Workload::UdpEcho { .. } | Workload::MultishotUdp { .. }
        );

        let flow = plan.flow;
        let bursts = plan.bursts;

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
        } else if plan.response_bytes.is_some() {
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

        for plan in group {
            let row = &plan.row;
            let runtime = series(plan)?;

            if summary.is_some() {
                metrics.insert(runtime.clone(), row.scores());
            }

            let first = row.attempts.first();

            let samples = row
                .attempts
                .iter()
                .find(|a| a.result.is_ok())
                .and_then(|a| a.reports.as_ref())
                .map(socket_samples)
                .unwrap_or_default();

            let attempts = row
                .attempts
                .iter()
                .map(|attempt| {
                    json!({
                        "number": attempt.repetition,
                        "execution_order": attempt.execution_order,
                        "started_unix_ms": attempt.started_unix_ms,
                        "ssh_retries": attempt.ssh_retries,
                        "file": filename(plan.number, attempt.repetition),
                        "error": attempt.result.as_ref().err(),
                    })
                })
                .collect::<Vec<_>>();

            let error = if row.successes == 0 {
                Some(
                    first
                        .and_then(|a| a.result.as_ref().err())
                        .map_or("Not run", String::as_str),
                )
            } else {
                None
            };

            let distributions: BTreeMap<_, _> = titles.iter().zip(&row.stats).collect();

            statistics.push(json!({
                "warmup_ms": plan.settings["warmup_ms"],
                "scenario": plan.settings, "name": plan.plan.scenario, "repetitions": repetitions, "complete": row.is_complete(), "idle_ms": plan.idle_ms, "profile": plan.profile, "payload_bytes": plan.payload_bytes,
                "concurrency": plan.concurrency,
                "runtime": plan.runtime, "series": runtime, "attempts": attempts,
                "runtime_version": environment.runtime_version(plan.runtime),
                "runtime_settings": runtime::settings(plan.plan).collect::<Vec<_>>(),
                "successful": row.successes, "metrics": distributions,
            }));

            data.push(json!({
                "runtime": runtime,
                "version": environment.runtime_version(plan.runtime).unwrap_or("—"),
                "samples": samples, "counters": row.counters(),
                "file": first.map(|a| filename(plan.number, a.repetition)), "attempts": attempts, "successful": row.successes,
                "values": row.cells(), "incomplete": !row.is_complete(),
                "error": error,
            }));
        }

        let bytes = plan.payload_bytes;

        let mut size = match plan.response_bytes {
            Some(response_bytes) => format!(
                "{} request → {} response",
                size_label(bytes),
                size_label(response_bytes)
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

            let title = format!("{} · {name}{suffix} · {size}", plan.plan.run + 1);

            if is_exchange {
                summary.add_weighted(title, metrics, &[0.5, 0.2, 0.3])
            } else {
                let width = metrics.values().map(Vec::len).max().unwrap_or_default();
                summary.add(title, metrics, width.max(1))
            }
        });

        let mut changes = Vec::new();

        if let [baseline, comparison] = group
            && let (Some(base), Some(candidate)) = (baseline.feature, comparison.feature)
            && baseline.row.is_complete()
            && comparison.row.is_complete()
        {
            changes.push(format!("{candidate} relative to {base}"));

            let pairs = baseline.row.stats.iter().zip(&comparison.row.stats);

            for (metric, (a, b)) in chart_titles.iter().zip(pairs) {
                let baseline = a.median;

                if baseline > 0. {
                    let delta = 100. * (b.median / baseline - 1.);
                    changes.push(format!("{metric} {delta:+.2}%"));
                }
            }
        }

        sections.push(json!({
            "changes": changes.join(" · "), "send": is_send, "buffers": is_buffers, "multi": is_feature && !is_send && !is_buffers,
            "fixed": is_fixed, "receive_counters": is_feature && !is_send,
            "id": id, "number": plan.plan.run + 1, "run": settings, "size": size,
            "profile": plan.profile, "streaming": is_streaming, "slow": is_slow,
            "name": name, "churn": is_churn,
            "idle_ms": plan.idle_ms, "abrupt": is_abrupt, "udp": is_udp, "flow": flow, "bursts": bursts,
            "cycles": settings["cycles_per_client"], "half_close": plan.response_bytes.is_some(),
            "settings": socket_settings(plan.plan),
            "protocol": if is_udp || flow.is_some() { "UDP" } else { "TCP" },
            "plots": plots, "rows": data, "titles": titles, "columns": titles.len(),
        }));
    }

    let mut template = TinyTemplate::new();

    template.add_formatter("runtime_options", |options, output| {
        if let Some(options) = options.as_object() {
            if options.is_empty() {
                output.push_str("Defaults");
            }

            for (name, value) in options {
                tinytemplate::format(&json!(name), output)?;
                output.push_str(" = ");
                tinytemplate::format(value, output)?;
                output.push_str("<br>");
            }
        }

        Ok(())
    });
    template.add_template("summary", summary::TEMPLATE)?;
    template.add_template("index", include_str!("index.html.tt"))?;

    let summary = summary.map(|table| {
        table.context("Only complete series are scored. TCP request/response uses requests/s (50%), P50 RTT (20%) and P99 RTT (30%). Other scenarios use equal weights. UDP echo uses replies/s, mean RTT and delivery percentage. Streaming uses total throughput. Connection tests use connection or reset rate, mean cycle time and mean connect time or TTFB. Idle uses all four metrics. UDP also scores delivery percentage (100 minus loss), with delivered packets/s for one-way traffic and complete burst percentage for bursts. Maximum latency and duplicate units are diagnostic only.")
    });

    let scaling = scaling::charts(plans)?;
    let environment = environment.context(plans.iter().map(|variant| variant.plan));

    let context = json!({
        "scaling": scaling,
        "loadgen_threads": first_plan.plan.loadgen_threads,
        "warmup_ms": first_plan.settings["warmup_ms"],
        "feature": is_feature, "repetitions": repetitions, "repeated": repetitions > 1,
        "environment": environment, "sections": sections, "css": include_str!("style.css"),
        "summary_css": summary::CSS,
        "summary": summary,
    });

    Ok((template.render("index", &context)?, statistics))
}

////////////////////////////////////////////////////////////////////////////////

#[cfg(test)]
mod tests {
    use std::collections::BTreeMap;
    use std::fs;
    use std::net::SocketAddr;

    use anyhow::Result;
    use common::probe::Snapshot;
    use common::proto::{EchoLoad, Metrics, Runtime, SendLoad, SendMode, TcpServer, Workload};
    use orchestrator::{Build, BuildTarget, Libc};
    use serde_json::Value;
    use tempfile::tempdir;

    use crate::config::Config;
    use crate::fixtures::{plan, udp_send};

    use super::{Environment, Measurement, Series, write, write_measurement};

    #[test]
    fn udp_scaling_separates_target_rate_and_stream_count() -> Result<()> {
        let mut plans = Vec::new();
        for streams in [4, 1] {
            for rate in [10000, 1000, 0] {
                plans.push(udp_send(Runtime::Arctic, streams, rate));
            }
        }

        let groups: Vec<_> = (0..plans.len()).map(|i| i..i + 1).collect();
        let series: Vec<_> = plans
            .iter()
            .enumerate()
            .map(|(index, plan)| Series {
                plan,
                measurements: vec![Measurement {
                    repetition: 1,
                    execution_order: index + 1,
                    started_unix_ms: 42,
                    ssh_retries: 0,
                    udp_tag: Some(123),
                    reports: None,
                    result: Ok(Metrics::UdpFlow {
                        sent_per_s: 1000.,
                        delivered_per_s: 990.,
                        delivered_bytes_per_s: 990. * 512.,
                        loss_percent: 1.,
                        complete_bursts_percent: None,
                    }),
                }],
            })
            .collect();

        let temp = tempdir()?;
        let dir = temp.path();

        let target = BuildTarget {
            triple: "x86_64-unknown-linux-gnu".into(),
            arch: "x86_64",
            libc: Libc::Glibc,
            libc_version: None,
            kernel_release: "6.12".into(),
            distro: None,
            version_id: None,
            codename: None,
        };

        let build = Build {
            package: "server",
            binary: "udp_flow",
            target: &target,
        };

        let mut snapshot = Snapshot::default();

        snapshot
            .system
            .insert("CPU model".into(), "<test CPU>".into());

        snapshot
            .udp
            .insert("net.ipv4.udp_mem".into(), "1 2 3".into());

        snapshot
            .tcp
            .insert("net.ipv4.tcp_mem".into(), "4 5 6".into());

        snapshot
            .common
            .insert("net.core.somaxconn".into(), "4096".into());

        let snapshots = BTreeMap::from([("server", snapshot)]);
        let environment = Environment::new(42, [build].into_iter(), snapshots);
        let mut attempt = plans[0].clone();

        if let Workload::UdpFlow {
            server, loadgen, ..
        } = &mut attempt.workload
        {
            server.flow.tag = 123;
            loadgen.tag = 123;
        }

        let record = write_measurement(
            dir,
            1,
            &attempt,
            &series[0].measurements[0],
            1,
            &environment,
        )?;

        assert_eq!(record, fs::read(dir.join("001.json"))?);
        assert_eq!(record.last(), Some(&b'\n'));
        let first: Value = serde_json::from_slice(&fs::read(dir.join("001.json"))?)?;
        let flow = &first["plan"]["workload"]["udp_flow"];
        assert_eq!(flow["server"]["tag"], 123);
        assert_eq!(flow["loadgen"]["tag"], 123);
        let context = &first["context"];
        let machines = &context["machines"];
        let server = &machines["server"];
        assert_eq!(context["suite_unix_ms"], 42);
        assert_eq!(server["system"]["CPU model"], "<test CPU>");
        assert_eq!(server["sysctls"]["net.ipv4.udp_mem"], "1 2 3");
        assert_eq!(server["sysctls"]["net.core.somaxconn"], "4096");
        assert!(server["sysctls"].get("net.ipv4.tcp_mem").is_none());
        assert_eq!(server["worker"], "udp_flow");
        assert_eq!(server["parameters"]["tag"], 123);
        assert_eq!(first["driver_parameters"]["tag"], 123);
        assert_eq!(first["summary"]["delivered_per_s"], 990.);
        assert_eq!(first["concurrency"], 4);
        assert!(first["runtime_version"].is_string());
        assert!(context["socket_settings"].is_array());
        let profiles = &context["runtime_settings"];
        assert_eq!(profiles[0]["runtime"], "arctic");
        assert_eq!(profiles[0]["options"]["sq_entries"], common::SQ_ENTRIES);
        assert_eq!(profiles[1]["executor"], "multi-thread");
        assert_eq!(profiles[1]["worker_threads"], 1);
        assert!(profiles.get(2).is_none());
        assert!(machines.get("upstream").is_none());

        write(dir, &series, &groups, 1, &environment)?;
        let page = fs::read_to_string(dir.join("index.html"))?;
        let stats: Vec<Value> = serde_json::from_slice(&fs::read(dir.join("index.stats.json"))?)?;
        assert!(page.contains("&lt;test CPU&gt;"));
        assert!(page.contains("net.ipv4.udp_mem"));
        assert!(!page.contains("TCP settings"));
        assert_eq!(stats.len(), 6);
        assert_eq!(stats[0]["runtime_settings"], *profiles);
        assert!(page.contains("Runtime settings"));
        assert!(page.contains("wake_batch_size = 61"));
        assert!(page.contains("sqpoll = false"));
        assert_eq!(page.matches("sq_entries = 1024").count(), 1);
        assert_eq!(page.matches("median Delivered/s vs Streams").count(), 3);
        assert_eq!(page.matches("median Sent/s vs Target rate").count(), 2);
        assert_eq!(page.matches("median Loss (%) vs Target rate").count(), 2);
        assert_eq!(page.matches("unlimited · median").count(), 3);
        Ok(())
    }

    #[test]
    fn proxy_context_uses_actual_workers_without_ssh_credentials() -> Result<()> {
        let config: Config = toml::from_str(
            r#"
            [machines.server]
            ssh = "private-host"
            ip = "10.0.0.2"
            [machines.loadgen]
            ssh = "private-client"
            [machines.upstream]
            ssh = "private-backend"
            ip = "10.0.0.3"
            [scenarios.tcp_proxy]
            port = 9000
            upstream_port = 9001
            connections = 1
            requests_per_connection = 10
            runtimes = ["glommio"]
        "#,
        )?;

        let schedule = config.schedule()?;
        let environment = Environment::new(42, std::iter::empty(), BTreeMap::new());
        let context = environment.measurement(&schedule.plans()[0])?;
        let machines = &context["machines"];
        let upstream = &machines["upstream"];
        assert_eq!(upstream["worker"], "tcp");
        assert_eq!(upstream["parameters"]["address"], "10.0.0.3:9001");
        assert_eq!(upstream["runtime"], "tokio");
        let settings = &context["runtime_settings"][2];
        assert_eq!(settings["role"], "upstream");
        assert_eq!(settings["executor"], "multi-thread");
        assert!(machines["server"]["runtime_revision"].is_string());
        assert!(!context.to_string().contains("private-"));
        Ok(())
    }

    #[test]
    fn separates_pages_and_keeps_failed_and_missing_attempts_in_place() -> Result<()> {
        let address = SocketAddr::from(([127, 0, 0, 1], 9000));
        let echo = |connections| {
            let workload = Workload::TcpEcho {
                server: TcpServer {
                    address,
                    buffer_bytes: 65536,
                    runtime: Runtime::Tokio,
                    is_abrupt: false,
                    upstream: None,
                    half_close: None,
                },
                loadgen: EchoLoad {
                    address,
                    connections,
                    requests_per_connection: 10,
                    payload_bytes: 64,
                    warmup_ms: 0,
                    streaming_echo: false,
                    traffic: None,
                },
                upstream: None,
            };

            plan(0, "tcp_echo", workload)
        };

        let send = |payload_bytes, mode| {
            let load = SendLoad {
                address,
                connections: 1,
                bytes_per_connection: 128,
                payload_bytes,
                mode,
                warmup_ms: 0,
            };
            plan(1, "send_zc", Workload::TcpSend(load))
        };

        let plans = [
            echo(1),
            echo(32),
            send(64, SendMode::Send),
            send(64, SendMode::SendZc),
            send(128, SendMode::Send),
            send(128, SendMode::SendZc),
        ];
        let groups = [0..1, 1..2, 2..4, 4..6];
        let sample = |repetition, execution_order, result| Measurement {
            repetition,
            execution_order,
            started_unix_ms: 42,
            ssh_retries: 0,
            udp_tag: None,
            reports: None,
            result,
        };
        let success = |repetition, order| {
            sample(
                repetition,
                order,
                Ok(Metrics::Send {
                    delivered_mib_per_s: 100.,
                    cpu_ms_per_gib: 20.,
                    elapsed_ms: 10.,
                    operations: 1,
                }),
            )
        };

        let measurements = [
            vec![
                sample(1, 1, Err("<failed>".into())),
                sample(2, 2, Err("<failed>".into())),
            ],
            vec![],
            vec![success(1, 3), success(2, 6)],
            vec![success(1, 4), success(2, 5)],
            vec![success(1, 7), success(2, 9)],
            vec![success(1, 8)],
        ];

        let series: Vec<_> = plans
            .iter()
            .zip(measurements)
            .map(|(plan, measurements)| Series { plan, measurements })
            .collect();

        let temp = tempdir()?;
        let dir = temp.path();
        let environment = Environment::default();
        for (index, item) in series.iter().enumerate() {
            for measurement in &item.measurements {
                write_measurement(dir, index + 1, item.plan, measurement, 2, &environment)?;
            }
        }

        let failed: Value = serde_json::from_slice(&fs::read(dir.join("001-r02.json"))?)?;
        assert_eq!(failed["measurement"]["result"]["Err"], "<failed>");
        assert_eq!(failed["error"], "<failed>");
        assert_eq!(failed["repetitions"], 2);
        assert!(failed.get("summary").is_none());
        assert!(dir.join("003-r02.json").is_file());
        assert!(!dir.join("results.json").exists());

        write(dir, &series, &groups, 2, &environment)?;
        let runtime = fs::read_to_string(dir.join("index.html"))?;
        let features = fs::read_to_string(dir.join("io-uring.html"))?;

        let stats: Vec<Value> =
            serde_json::from_slice(&fs::read(dir.join("io-uring.stats.json"))?)?;

        assert!(runtime.contains("&lt;failed&gt;"));
        assert!(runtime.contains("Not run"));
        assert!(runtime.contains("TCP echo · 64 B · concurrency 32"));
        assert!(!runtime.contains("002.json"));
        assert!(!runtime.contains("send_zc"));
        assert!(runtime.contains("event_interval = 61"));
        assert!(!runtime.contains("wake_batch_size"));
        assert!(features.contains("wake_batch_size = 61"));
        assert!(!features.contains("event_interval"));
        assert!(features.contains("003-r02.json"));
        assert!(dir.join("003-r02.json").is_file());
        assert_eq!(features.matches("send_zc relative to send").count(), 1);
        assert_eq!(stats[3]["successful"], 1);
        assert_eq!(stats[3]["complete"], false);
        assert!(dir.join("results.json").is_file());
        Ok(())
    }
}
