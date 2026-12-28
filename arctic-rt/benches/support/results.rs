//! On-disk format shared by the non-Criterion benches and the HTML report.
#[path = "artifacts.rs"]
mod artifacts;

pub use artifacts::{criterion_home, runtime_version};

use serde::{Deserialize, Serialize};

#[derive(Serialize, Deserialize)]
pub struct Batch {
    pub suite: String,
    pub profile: String,
    pub runtime: String,
    #[serde(default)]
    pub runtime_version: Option<String>,
    pub results: Vec<ResultRow>,
}

#[derive(Serialize, Deserialize)]
pub struct ResultRow {
    pub scenario: String,
    pub metric: Metric,
}

// Keep the on-disk keys stable while comparing both cancellation methods in one series group.
pub fn series<'a>(runtime: &'a str, scenario: &'a str) -> (&'a str, std::borrow::Cow<'a, str>) {
    if runtime == "arctic"
        && let Some(tasks) = scenario.strip_prefix("cancel_scoped/")
    {
        return ("arctic-scoped", format!("cancellation/{tasks}").into());
    }

    (runtime, scenario.into())
}

#[derive(Serialize, Deserialize)]
pub enum Metric {
    Timing {
        ns: f64,
        allocs: f64,
        bytes: f64,
        peak: isize,
    },
    Accuracy {
        median_us: f64,
        min_us: f64,
        max_us: f64,
        early: usize,
        samples: usize,
    },
}
