//! On-disk format shared by the non-Criterion benches and the HTML report.
use std::path::PathBuf;
use std::process::Command;

use serde::{Deserialize, Serialize};

#[derive(Serialize, Deserialize)]
pub struct Batch {
    pub suite: String,
    pub profile: String,
    pub runtime: String,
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

// Match Criterion's directory resolution, including workspace and custom target directories.
pub fn criterion_home() -> PathBuf {
    if let Some(home) = std::env::var_os("CRITERION_HOME") {
        return home.into();
    }

    if let Some(target) = std::env::var_os("CARGO_TARGET_DIR") {
        return PathBuf::from(target).join("criterion");
    }

    let output = Command::new(env!("CARGO"))
        .current_dir(env!("CARGO_MANIFEST_DIR"))
        .args(["metadata", "--no-deps", "--format-version=1"])
        .output()
        .expect("locate Cargo target directory");

    let metadata: serde_json::Value =
        serde_json::from_slice(&output.stdout).expect("cargo metadata");

    PathBuf::from(
        metadata["target_directory"]
            .as_str()
            .expect("target directory"),
    )
    .join("criterion")
}
