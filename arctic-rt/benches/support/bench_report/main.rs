//! Assemble a standalone runtime comparison from the latest local benchmark data.
//!
//! ```sh
//! # Optional: refresh the suites you want to compare.
//! cargo bench -p arctic-rt --bench compare
//! cargo bench -p arctic-rt --bench tasks --bench nop --bench bench_timers
//! cargo bench -p arctic-rt --bench bench_report
//! ```
//!
//! Open `target/criterion/arctic/index.html`. Profiles and suites are grouped separately.
//! Filtered runs replace only the selected results. For an isolated report, set the same
//! absolute `CRITERION_HOME` for all benchmark and report commands. The system panel
//! describes the report host; older Criterion data has no host metadata.
//!
mod chart;
#[path = "../profile.rs"]
mod profile;
#[path = "../results.rs"]
mod results;
mod summary;
mod system;

use std::collections::{BTreeMap, BTreeSet};
use std::fs;
use std::path::Path;
use std::time::SystemTime;

use profile::{EVENT_INTERVAL, EXPECTED_CQ_ENTRIES, Profile, SQ_ENTRIES};
use results::{Batch, Metric, criterion_home};
use serde::Deserialize;
use serde_json::{Value, json};
use tinytemplate::TinyTemplate;
use walkdir::WalkDir;

use self::summary::Summary;

type Result<T> = std::result::Result<T, Box<dyn std::error::Error>>;

#[derive(Deserialize)]
struct Benchmark {
    group_id: String,
    function_id: Option<String>,
    value_str: Option<String>,
    throughput: Option<BTreeMap<String, u64>>,
}

#[derive(Deserialize)]
struct Estimates {
    slope: Option<Estimate>,
    mean: Estimate,
}

#[derive(Deserialize)]
struct Estimate {
    point_estimate: f64,
    confidence_interval: Interval,
}

#[derive(Deserialize)]
struct Interval {
    lower_bound: f64,
    upper_bound: f64,
}

struct Row {
    parameter: Option<u64>,
    runtime: String,
    version: Option<String>,
    value: f64,
    metrics: Vec<f64>,
    cells: Vec<String>,
    link: Option<String>,
}

#[derive(Clone, Copy, PartialEq)]
enum Kind {
    Criterion,
    Timing,
    Accuracy,
}

impl Kind {
    fn columns(self) -> &'static [&'static str] {
        match self {
            Self::Criterion => &["ns/op", "ops/sec", "CI low", "CI high"],
            Self::Timing => &["ns/op", "ops/sec", "allocs/op", "B/op", "peak Δ B"],
            Self::Accuracy => &["median µs", "min µs", "max µs", "early"],
        }
    }
}

struct Card {
    axis: &'static str,
    kind: Kind,
    rows: Vec<Row>,
}

#[derive(Clone, Copy, PartialEq, Eq, PartialOrd, Ord)]
enum Suite {
    Tasks,
    Timers,
    IoUring,
    Network,
}

impl Suite {
    fn name(self) -> &'static str {
        match self {
            Self::Tasks => "Tasks",
            Self::Timers => "Timers",
            Self::IoUring => "io_uring",
            Self::Network => "Network",
        }
    }
}

type Sections = BTreeMap<(String, Suite), BTreeMap<String, Card>>;

fn add(
    sections: &mut Sections,
    profile: &str,
    suite: Suite,
    scenario: &str,
    kind: Kind,
    mut row: Row,
) {
    let (title, axis) = if let Some((title, suffix)) = scenario.rsplit_once('/')
        && let Ok(x @ 1..) = suffix.trim_end_matches("ms").parse::<u64>()
    {
        row.parameter = Some(x);

        let axis = match (suite, kind) {
            (_, Kind::Accuracy) => "Delay (ms)",
            (Suite::Timers, _) => "Timers",
            (Suite::Network, _) => "Connections",
            _ => "Tasks",
        };

        (title, axis)
    } else {
        (scenario, "")
    };

    let card = sections
        .entry((profile.into(), suite))
        .or_default()
        .entry(title.into())
        .or_insert_with(|| Card {
            axis,
            kind,
            rows: Vec::new(),
        });

    assert!(card.kind == kind, "inconsistent units for {scenario}");
    card.rows.push(row);
}

fn read<T: serde::de::DeserializeOwned>(path: &Path) -> Result<T> {
    serde_json::from_slice(&fs::read(path)?).map_err(|e| format!("{}: {e}", path.display()).into())
}

fn criterion(sections: &mut Sections, home: &Path, path: &Path) -> Result<bool> {
    let dir = path.parent().unwrap();
    let bench: Benchmark = read(path)?;

    // Old Criterion task groups may still be present after upgrading the suite.
    let Some(profile) = bench.group_id.strip_prefix("tcp_echo/") else {
        return Ok(false);
    };

    let (Some(runtime), Some(parameter), Some(elements)) = (
        bench.function_id,
        bench.value_str,
        bench.throughput.and_then(|t| t.get("Elements").copied()),
    ) else {
        return Ok(false);
    };

    if elements == 0 || !dir.join("estimates.json").exists() {
        return Ok(false);
    }

    let estimates_path = dir.join("estimates.json");
    let estimates: Estimates = read(&estimates_path)?;
    let version_path = dir.join("runtime-version.txt");
    let modified = estimates_path.metadata()?.modified()?;

    let version = fs::metadata(&version_path)
        .and_then(|m| m.modified())
        .ok()
        .filter(|time| *time >= modified)
        .and_then(|_| fs::read_to_string(&version_path).ok());

    // Criterion's typical estimate is the regression slope, or mean for flat sampling.
    let estimate = estimates.slope.unwrap_or(estimates.mean);
    let ops = elements as f64;
    let ns = estimate.point_estimate / ops;
    let ci = estimate.confidence_interval;
    let report = dir.parent().unwrap().join("report/index.html");

    let link = report
        .is_file()
        .then(|| format!("../{}", report.strip_prefix(home).unwrap().display()));

    let parameter = parameter.trim_end_matches("conn").replace("B_", " B/");

    add(
        sections,
        profile,
        Suite::Network,
        &format!("TCP Echo · {parameter}"),
        Kind::Criterion,
        Row {
            parameter: None,
            runtime,
            version,
            value: ns,
            metrics: vec![-ns],
            link,
            cells: vec![
                format!("{ns:.2}"),
                format!("{:.0}", 1e9 / ns),
                format!("{:.2}", ci.lower_bound / ops),
                format!("{:.2}", ci.upper_bound / ops),
            ],
        },
    );

    Ok(true)
}

fn custom(sections: &mut Sections, batch: Batch) -> bool {
    let suite = match batch.suite.as_str() {
        "tasks" => {
            if batch.results.iter().any(|r| r.scenario == "spawn") {
                eprintln!(
                    "Skipping legacy tasks data for {}/{}; rerun cargo bench -p arctic-rt --bench tasks",
                    batch.profile, batch.runtime
                );
                return false;
            }
            Suite::Tasks
        }
        "bench_timers" => Suite::Timers,
        "nop" => Suite::IoUring,
        _ => return false,
    };
    for result in batch.results {
        let (kind, value, metrics, cells) = match result.metric {
            Metric::Timing {
                ns,
                allocs,
                bytes,
                peak,
            } => (
                Kind::Timing,
                ns,
                vec![-ns, -allocs, -bytes, -(peak as f64)],
                vec![
                    format!("{ns:.2}"),
                    format!("{:.0}", 1e9 / ns),
                    format!("{allocs:.4}"),
                    format!("{bytes:.2}"),
                    peak.to_string(),
                ],
            ),
            Metric::Accuracy {
                median_us,
                min_us,
                max_us,
                early,
                samples,
            } => (
                Kind::Accuracy,
                median_us,
                vec![
                    -median_us.abs(),
                    -min_us.abs(),
                    -max_us.abs(),
                    -(early as f64 / samples as f64),
                ],
                vec![
                    format!("{median_us:.2}"),
                    format!("{min_us:.2}"),
                    format!("{max_us:.2}"),
                    format!("{early}/{samples}"),
                ],
            ),
        };

        let (runtime, scenario) = results::series(&batch.runtime, &result.scenario);
        add(
            sections,
            &batch.profile,
            suite,
            &scenario,
            kind,
            Row {
                parameter: None,
                runtime: runtime.into(),
                version: batch.runtime_version.clone(),
                value,
                metrics,
                cells,
                link: None,
            },
        );
    }
    true
}

fn scenario(label: &str) -> (usize, &str) {
    const SCENARIOS: &[(&str, &str)] = &[
        ("spawn", "Spawn"),
        ("spawn_join", "Spawn + join"),
        ("yield", "Yield"),
        ("wakeup", "Wakeup"),
        ("ping_pong_waker", "Ping-pong (Waker)"),
        ("ping_pong_channel", "Ping-pong (Channel)"),
        ("cancellation", "Cancellation"),
        ("create", "Creation"),
        ("expire", "Expiration"),
        ("cancel", "Cancellation"),
        ("accuracy", "Accuracy"),
        ("nop", "NOP"),
    ];

    if let Some(index) = SCENARIOS.iter().position(|&(key, _)| key == label) {
        return (index, SCENARIOS[index].1);
    }

    // TCP echo cards are ordered by payload size, not its string representation.
    let size = label.split_whitespace().find_map(|s| s.parse().ok());
    (size.unwrap_or(usize::MAX), label)
}

fn render_card(title: &str, card: &mut Card, group: &str, summary: &mut Summary) -> Result<Value> {
    card.rows.sort_by(|a, b| {
        a.parameter
            .cmp(&b.parameter)
            .then(a.runtime.cmp(&b.runtime))
    });

    let xs: BTreeSet<_> = card.rows.iter().filter_map(|r| r.parameter).collect();
    let mut legend = Vec::new();

    if xs.len() > 1 {
        for name in card
            .rows
            .iter()
            .map(|r| &r.runtime)
            .collect::<BTreeSet<_>>()
        {
            let color = chart::color(name);

            legend.push(
                json!({"name":name,"color":format!("#{:02x}{:02x}{:02x}",color.0,color.1,color.2)}),
            );
        }
    }

    let plot = |value: fn(&Row) -> f64| {
        if xs.len() > 1 {
            chart::lines(&card.rows, &xs, card.axis, value)
        } else {
            chart::bars(&card.rows, value)
        }
    };

    let title = match xs.first() {
        Some(x) if xs.len() == 1 => format!("{title} · {}: {x}", card.axis),
        _ => title.to_owned(),
    };

    // The sorted rows align the same parameter values across runtimes.
    let mut metrics = BTreeMap::<String, Vec<f64>>::new();

    for row in &card.rows {
        metrics
            .entry(row.runtime.clone())
            .or_default()
            .extend_from_slice(&row.metrics);
    }

    let width = xs.len().max(1) * card.rows.first().map_or(0, |row| row.metrics.len());
    let id = summary.add(format!("{group} · {title}"), metrics, width);

    let rows: Vec<_> = card
        .rows
        .iter()
        .map(|r| {
            json!({
                "name": r.runtime, "version": r.version.as_deref().unwrap_or("—"),
                "cells": r.cells, "link": r.link, "parameter": r.parameter,
            })
        })
        .collect();

    let accuracy = card.kind == Kind::Accuracy;

    let mut plots = vec![json!({
        "unit": if accuracy { "Median error · µs" } else { "Time · ns/op ↓" },
        "svg": plot(|r| r.value)?,
    })];

    if !accuracy {
        plots.push(json!({
            "unit": "Throughput · Mops/s ↑",
            "svg": plot(|r| 1_000.0 / r.value)?,
        }));
    }

    Ok(
        json!({"id":id, "title":title, "columns":card.kind.columns(), "rows":rows, "plots":plots,
        "axis":card.axis, "legend":legend,
        "scoped":card.rows.iter().any(|row| row.runtime == "arctic-scoped")}),
    )
}

fn profile_summary(sections: &Sections) -> Value {
    let profiles = [Profile::Matched, Profile::Defaults].map(|profile| {
        let count = sections.iter()
            .filter(|((name, _), _)| name == profile.name())
            .flat_map(|(_, cards)| cards.values())
            .map(|card| card.rows.len())
            .sum::<usize>();

        let description = match profile {
            Profile::Matched => "Align main ring sizes and scheduler intervals where supported. This is the default benchmark profile.",
            Profile::Defaults => "Keep each runtime’s own queue and scheduler settings, using the same drivers and timer backends.",
        };

        json!({"name":profile.name(), "description":description, "count":count, "missing":count == 0})
    });

    // Driver defaults are not exposed by all builders. Recheck the main rings with
    // strace -f -e io_uring_setup after changing runtime versions (see benches/README.md).
    let arctic = arctic_rt::IoUringOptions::default();

    let rows = [
        (
            "Arctic",
            Some(arctic.buffer_entries.get()),
            "wake_batch_size",
            Some(0),
        ),
        ("Tokio", None, "event_interval", Some(61)),
        ("Tokio-uring", Some(256), "event_interval (Tokio)", Some(61)),
        ("Compio", Some(1024), "event_interval", Some(61)),
        ("Glommio", Some(128), "native", None),
        ("Monoio", Some(1024), "native", None),
        ("Smol", None, "native", None),
    ]
    .map(|(name, sq, control, default_interval)| {
        let matched_interval = match name {
            "Arctic" | "Tokio" | "Compio" => Some(EVENT_INTERVAL),
            _ => default_interval,
        };

        json!({
            "name":name, "control":control,
            "version": results::runtime_version(&name.to_ascii_lowercase()).unwrap_or("—"),
            "matched_ring":sq.map(|_| format!("{SQ_ENTRIES} / {EXPECTED_CQ_ENTRIES}")),
            "default_ring":sq.map(|n| format!("{n} / {}", 2*n)),
            "matched_interval":matched_interval, "default_interval":default_interval,
            "has_interval":default_interval.is_some(), "has_ring":sq.is_some(),
        })
    });

    json!({"profiles":profiles,"rows":rows})
}

fn main() -> Result<()> {
    let home = criterion_home();
    let mut sections = Sections::new();
    let mut oldest = SystemTime::now();
    let mut latest = SystemTime::UNIX_EPOCH;

    for entry in WalkDir::new(&home) {
        let entry = entry?;
        let path = entry.path();

        if path.ends_with("new/benchmark.json") {
            if !criterion(&mut sections, &home, path)? {
                continue;
            }
        } else if path.starts_with(home.join("arctic-data"))
            && path.extension().is_some_and(|ext| ext == "json")
        {
            if !custom(&mut sections, read(path)?) {
                continue;
            }
        } else {
            continue;
        }

        let modified = entry.metadata()?.modified()?;
        oldest = oldest.min(modified);
        latest = latest.max(modified);
    }

    if sections.is_empty() {
        return Err("No results. Run cargo bench -p arctic-rt first.".into());
    }

    let settings = profile_summary(&sections);
    let mut summary = Summary::default();
    let mut groups = Vec::new();
    let mut count = 0;
    let mut charts = 0;

    for ((profile, suite), cards) in sections {
        let mut cards: Vec<_> = cards.into_iter().collect();
        cards.sort_by_key(|(title, _)| scenario(title).0);
        count += cards.iter().map(|(_, c)| c.rows.len()).sum::<usize>();

        charts += cards.len()
            + cards
                .iter()
                .filter(|(_, c)| c.kind != Kind::Accuracy)
                .count();

        let group = format!("{profile} · {}", suite.name());

        let cards = cards
            .iter_mut()
            .map(|(title, card)| render_card(scenario(title).1, card, &group, &mut summary))
            .collect::<Result<Vec<_>>>()?;

        groups.push(json!({"profile":profile,"suite":suite.name(),"cards":cards}));
    }

    let mut template = TinyTemplate::new();
    template.add_template("summary", summary::TEMPLATE)?;
    template.add_template("index", include_str!("index.html.tt"))?;

    let page = template.render(
        "index",
        &json!({"groups":groups, "count":count, "charts":charts,
        "settings":settings, "system":system::info(), "oldest":system::date(oldest), "latest":system::date(latest),
        "css":include_str!("style.css"), "summary_css": summary::CSS,
        "summary": summary.context("Lower is better for time per operation, allocations, bytes and peak memory. Timer accuracy uses absolute median, minimum and maximum errors and the early wake-up fraction. Criterion uses time only. Reciprocal throughput and confidence bounds are not scored. Each runtime needs all parameter values in the row.")}),
    )?;

    let output = home.join("arctic/index.html");
    fs::create_dir_all(output.parent().unwrap())?;
    fs::write(&output, page)?;
    println!("{count} results · {charts} charts · {}", output.display());
    Ok(())
}
