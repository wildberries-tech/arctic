use std::collections::BTreeSet;
use std::path::Path;
use std::process::Command;
use std::{env, fs, str};

use anyhow::{Context, Result, ensure};
use serde_json::Value;
use tempfile::tempdir;

const CLI: &str = env!("CARGO_BIN_EXE_net-benches");
const EXAMPLE: &str = include_str!("../loopback.toml");

#[test]
fn rejects_invalid_schedule_before_connecting() -> Result<()> {
    let temp = tempdir()?;
    let path = temp.path().join("invalid.toml");
    let output = temp.path().join("reports");
    fs::write(&path, EXAMPLE.replace("repetitions = 2", "repetitions = 0"))?;

    let result = Command::new(CLI).arg(path).arg(&output).output()?;
    let error = str::from_utf8(&result.stderr)?;
    assert!(!result.status.success());

    assert!(
        error.contains("measurement.repetitions must be positive"),
        "{error}"
    );

    assert!(result.stdout.is_empty());
    assert!(!output.try_exists()?);
    Ok(())
}

// Run ./tests/loopback.sh from arctic-rt/benches/net to use a temporary local sshd.
#[test]
#[ignore = "builds release workers and deploys them over loopback SSH, requires io_uring"]
fn mixed_suites() -> Result<()> {
    let temp = tempdir()?;
    let config = temp.path().join("loopback.toml");
    let output = temp.path().join("reports");
    let mut example: toml::Table = toml::from_str(EXAMPLE)?;

    if let Some(path) = env::var_os("BENCH_SSH_CONFIG") {
        let path = fs::canonicalize(path)?;
        let path = path.to_str().context("non-UTF-8 SSH config path")?;
        example.insert("ssh_config".into(), path.into());
    }

    fs::write(&config, toml::to_string(&example)?)?;

    let result = Command::new(CLI)
        .arg(config)
        .args(["--no-progress", "--output-dir"])
        .arg(&output)
        .output()?;

    let diagnostics = String::from_utf8_lossy(&result.stderr);
    ensure!(result.status.success(), "CLI failed: {diagnostics}");
    let mut dirs = fs::read_dir(output)?;
    let dir = dirs.next().context("missing run directory")??.path();
    assert!(dirs.next().is_none());
    let mut files = BTreeSet::new();

    for (index, line) in str::from_utf8(&result.stdout)?.lines().enumerate() {
        let record: Value = serde_json::from_str(line)?;

        let file = record["file"]
            .as_str()
            .context("missing measurement filename")?;

        let saved: Value = serde_json::from_slice(&fs::read(dir.join(file))?)?;
        assert_eq!(record, saved);
        assert!(files.insert(file.to_owned()));
        assert_eq!(record["execution_order"], index + 1);
        assert_eq!(record["repetitions"], 2);
        assert_eq!(record["warmup_ms"], 50);
        assert!(record["summary"].is_object());
        assert!(record["runtime_version"].is_string());

        if record["scenario"] == "tcp_fixed_buffers" {
            let reports = &record["reports"];

            let warmup = reports["loadgen"]["warmup_blocks"]
                .as_u64()
                .context("missing warmup count")?;

            assert!(warmup > 0);
            assert_eq!(reports["server"]["received_bytes"], 2 * 32 * 4096);
        }

        let is_proxy = record["scenario"] == "tcp_proxy";
        let machines = &record["context"]["machines"];
        assert_eq!(machines.get("upstream").is_some(), is_proxy);
        assert_eq!(record["reports"]["upstream"].is_object(), is_proxy);
    }

    assert_eq!(files.len(), 12);
    let environment: Value = serde_json::from_slice(&fs::read(dir.join("environment.json"))?)?;

    let workers = environment["workers"]
        .as_array()
        .context("missing workers")?;

    assert_eq!(workers.len(), 3);
    let series: Vec<Value> = serde_json::from_slice(&fs::read(dir.join("results.json"))?)?;
    assert_eq!(series.len(), 6);

    check_page(
        &dir,
        "index",
        &["tcp_echo", "tcp_echo", "tcp_proxy", "udp_echo"],
        &mut files,
    )?;

    check_page(&dir, "io-uring", &["tcp_fixed_buffers"; 2], &mut files)?;
    assert!(files.is_empty());
    Ok(())
}

fn check_page(
    dir: &Path,
    page: &str,
    scenarios: &[&str],
    files: &mut BTreeSet<String>,
) -> Result<()> {
    let html = fs::read_to_string(dir.join(format!("{page}.html")))?;
    let stats = fs::read(dir.join(format!("{page}.stats.json")))?;
    let rows: Vec<Value> = serde_json::from_slice(&stats)?;
    assert!(html.contains("<svg"));
    assert!(html.contains("Runtime settings"));
    assert_eq!(rows.len(), scenarios.len());

    for (row, scenario) in rows.iter().zip(scenarios) {
        assert_eq!(row["name"], *scenario);
        assert_eq!(row["complete"], true);
        assert_eq!(row["successful"], 2);
        let attempts = row["attempts"].as_array().context("missing attempts")?;
        assert_eq!(attempts.len(), 2);

        for attempt in attempts {
            let file = attempt["file"]
                .as_str()
                .context("missing attempt filename")?;

            assert!(
                files.remove(file),
                "duplicate or unknown measurement {file}"
            );

            assert!(html.contains(&format!("href=\"{file}\"")));
        }
    }

    Ok(())
}
