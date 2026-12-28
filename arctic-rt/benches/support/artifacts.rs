//! Metadata shared by measurement binaries and the report generator.

use std::path::PathBuf;
use std::process::Command;

// Embed the workspace lock at compile time. A cached run may outlive this checkout.
const LOCK: &str = include_str!("../../../Cargo.lock");

pub fn runtime_version(runtime: &str) -> Option<&'static str> {
    let package = match runtime {
        "arctic" | "arctic-scoped" | "arctic-btree" | "arctic-wheel" | "arctic-uring" => {
            "arctic-rt"
        }
        name => name,
    };

    // Cargo emits a name and a version at the start of each package record.
    // Do not guess if different releases of a crate are present in the graph.
    let mut versions = LOCK.split("[[package]]").filter_map(|entry| {
        let mut lines = entry.trim_start().lines();
        let name = lines.next()?.strip_prefix("name = \"")?.strip_suffix('"')?;

        if name != package {
            return None;
        }

        lines
            .next()?
            .strip_prefix("version = \"")?
            .strip_suffix('"')
    });

    let version = versions.next()?;
    versions.all(|other| other == version).then_some(version)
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
