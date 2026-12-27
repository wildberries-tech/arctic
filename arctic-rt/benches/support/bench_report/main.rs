//! Assemble a standalone runtime comparison from the latest local benchmark data.
//!
//! ```sh
//! # Optional: refresh the suites you want to compare.
//! cargo bench -p arctic-rt --bench compare --bench multi_task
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
#[path = "../results.rs"]
mod results;
mod system;

use std::collections::{BTreeMap, BTreeSet};
use std::fs;
use std::path::Path;
use std::time::SystemTime;

use results::{Batch, Metric, criterion_home};
use serde::Deserialize;
use serde_json::{Value, json};
use tinytemplate::TinyTemplate;
use walkdir::WalkDir;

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
    value: f64,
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

// Keep profiles and suites separate even when both measure e.g. spawn_join.
type Sections = BTreeMap<(String, String), BTreeMap<String, Card>>;

fn add(
    sections: &mut Sections,
    profile: &str,
    suite: &str,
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
            ("bench_timers", _) => "Timers",
            ("Criterion · tcp_echo", _) => "Connections",
            _ => "Tasks",
        };

        (title, axis)
    } else {
        (scenario, "")
    };

    let card = sections
        .entry((profile.into(), suite.into()))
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

    let Some((scenario, profile)) = bench.group_id.rsplit_once('/') else {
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

    let estimates: Estimates = read(&dir.join("estimates.json"))?;

    // Criterion's typical estimate is the regression slope, or mean for flat sampling.
    let estimate = estimates.slope.unwrap_or(estimates.mean);
    let ops = elements as f64;
    let ns = estimate.point_estimate / ops;
    let ci = estimate.confidence_interval;
    let report = dir.parent().unwrap().join("report/index.html");

    let link = report
        .is_file()
        .then(|| format!("../{}", report.strip_prefix(home).unwrap().display()));

    let parameter = match scenario {
        "spawn_join" | "yield" => format!("{scenario}/{parameter}"),
        "handoff" => parameter.replace("tasks", " tasks"),
        "tcp_echo" => parameter.trim_end_matches("conn").replace("B_", " B/"),
        _ => parameter,
    };

    add(
        sections,
        profile,
        &format!("Criterion · {scenario}"),
        &parameter,
        Kind::Criterion,
        Row {
            parameter: None,
            runtime,
            value: ns,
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

fn custom(sections: &mut Sections, batch: Batch) {
    for result in batch.results {
        let (kind, value, cells) = match result.metric {
            Metric::Timing {
                ns,
                allocs,
                bytes,
                peak,
            } => (
                Kind::Timing,
                ns,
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
                    format!("{median_us:.2}"),
                    format!("{min_us:.2}"),
                    format!("{max_us:.2}"),
                    format!("{early}/{samples}"),
                ],
            ),
        };

        add(
            sections,
            &batch.profile,
            &batch.suite,
            &result.scenario,
            kind,
            Row {
                parameter: None,
                runtime: batch.runtime.clone(),
                value,
                cells,
                link: None,
            },
        );
    }
}

fn order(label: &str) -> (&str, Vec<u64>) {
    let prefix = label.split(|c: char| c.is_ascii_digit()).next().unwrap();

    let numbers = label
        .split(|c: char| !c.is_ascii_digit())
        .filter_map(|s| s.parse().ok())
        .collect();

    (prefix, numbers)
}

fn render_card(title: &str, card: &mut Card) -> Result<Value> {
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

    let rows: Vec<_> = card
        .rows
        .iter()
        .map(|r| json!({"name":r.runtime,"cells":r.cells,"link":r.link,"parameter":r.parameter}))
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
        json!({"title":title, "columns":card.kind.columns(), "rows":rows, "plots":plots,
        "axis":card.axis, "legend":legend}),
    )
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
            custom(&mut sections, read(path)?);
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

    let mut groups = Vec::new();
    let mut count = 0;
    let mut charts = 0;

    for ((profile, suite), cards) in sections {
        let mut cards: Vec<_> = cards.into_iter().collect();
        cards.sort_by(|a, b| order(&a.0).cmp(&order(&b.0)));
        count += cards.iter().map(|(_, c)| c.rows.len()).sum::<usize>();

        charts += cards.len()
            + cards
                .iter()
                .filter(|(_, c)| c.kind != Kind::Accuracy)
                .count();

        let cards = cards
            .iter_mut()
            .map(|(title, card)| render_card(title, card))
            .collect::<Result<Vec<_>>>()?;

        groups.push(json!({"profile":profile,"suite":suite,"cards":cards}));
    }

    let mut template = TinyTemplate::new();
    template.add_template("index", include_str!("index.html.tt"))?;

    let page = template.render(
        "index",
        &json!({"groups":groups, "count":count, "charts":charts,
        "system":system::info(), "oldest":system::date(oldest), "latest":system::date(latest),
        "css":include_str!("style.css")}),
    )?;

    let output = home.join("arctic/index.html");
    fs::create_dir_all(output.parent().unwrap())?;
    fs::write(&output, page)?;
    println!("{count} results · {charts} charts · {}", output.display());
    Ok(())
}
