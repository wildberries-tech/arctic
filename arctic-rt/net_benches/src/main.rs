mod remote;
mod report;
mod scenario;

use std::collections::{BTreeMap, BTreeSet};
use std::path::PathBuf;
use std::process::{Command, Stdio};
use std::thread;
use std::time::{Duration, SystemTime, UNIX_EPOCH};
use std::{env, fs};

use anyhow::{Context, Result, ensure};
use serde_json::{Value, json};

use crate::remote::Session;
use crate::report::{Measurement, Metrics};
use crate::scenario::{Config, Plan, Scenario, Worker};

fn build(plans: &[Plan<'_>]) -> Result<BTreeMap<String, PathBuf>> {
    let mut binaries = BTreeSet::new();

    for plan in plans {
        binaries.insert(plan.driver.binary);
        binaries.extend(plan.services.iter().map(|service| service.binary));
    }

    let mut cargo = Command::new("cargo");

    cargo.current_dir(env!("CARGO_MANIFEST_DIR")).args([
        "build",
        "--release",
        "--features",
        "workers",
        "--target",
        "x86_64-unknown-linux-gnu",
        "--message-format=json-render-diagnostics",
    ]);

    for binary in &binaries {
        cargo.args(["--bin", binary]);
    }

    let output = cargo.stderr(Stdio::inherit()).output()?;
    ensure!(output.status.success(), "worker build failed");
    let mut paths = BTreeMap::new();

    for line in String::from_utf8(output.stdout)?.lines() {
        let message: Value = serde_json::from_str(line)?;
        let name = message["target"]["name"].as_str();
        let path = message["executable"].as_str();

        if let (Some(name), Some(path)) = (name, path) {
            paths.insert(name.to_owned(), PathBuf::from(path));
        }
    }

    Ok(paths)
}

fn execute(
    plan: &Plan<'_>,
    scenario: &Scenario,
    paths: &BTreeMap<String, PathBuf>,
) -> Result<Value> {
    let start = |worker: &Worker<'_>| {
        let path = paths
            .get(worker.binary)
            .with_context(|| format!("no artifact for {}", worker.binary))?;

        Session::start(worker, path)
    };

    let mut services = Vec::new();

    for worker in &plan.services {
        let mut service = start(worker)?;

        service
            .ready()
            .with_context(|| format!("starting {}", worker.binary))?;

        services.push(service);
    }

    let mut driver = start(&plan.driver)?;

    if let Some(idle_ms) = plan.idle_ms {
        let server = services.last_mut().context("missing idle server")?;
        driver.ready().context("warming up idle connections")?;
        server.signal(b'I')?;
        server.ready().context("starting idle measurement")?;
        thread::sleep(Duration::from_millis(idle_ms));
        server.signal(b'S')?;
        server.ready().context("finishing idle measurement")?;
        driver.signal(b'W')?;
    }

    let mut reports = vec![driver.finish()?];

    if let Some(spec) = scenario.udp_flow() {
        // UDP has no EOF. Leave the receiver running for packets still in flight.
        thread::sleep(Duration::from_millis(spec.drain_ms));
    }

    while let Some(service) = services.pop() {
        reports.push(service.stop()?);
    }

    Ok(Value::Array(reports))
}

fn main() -> Result<()> {
    let mut args = env::args_os().skip(1);

    let file = args
        .next()
        .context("usage: net-benches CONFIG.toml [OUTPUT_DIR]")?;

    let root = args
        .next()
        .map(PathBuf::from)
        .unwrap_or_else(|| PathBuf::from(env!("CARGO_MANIFEST_DIR")).join("target/reports"));

    ensure!(args.next().is_none(), "unexpected arguments");
    let config: Config = toml::from_str(&fs::read_to_string(file)?)?;
    let plans = config.plans()?;
    let paths = build(&plans)?;
    let timestamp = SystemTime::now().duration_since(UNIX_EPOCH)?.as_millis();
    let dir = root.join(timestamp.to_string());
    fs::create_dir_all(&dir)?;

    let mut measurements = Vec::with_capacity(plans.len());
    let mut failures = 0;

    for (i, plan) in plans.iter().enumerate() {
        let file = format!("{:03}.json", i + 1);
        let path = dir.join(&file);

        let workload = match plan.idle_ms {
            Some(ms) => format!(
                "{} idle connections for {ms} ms",
                plan.driver.params["connections"]
            ),
            None => format!("{:?} {} B", plan.profile, plan.payload_bytes),
        };

        eprintln!(
            "{}/{} {:?} {workload} -> {}",
            i + 1,
            plans.len(),
            plan.runtime,
            path.display()
        );

        let mut report = json!({
            "run": config.runs[plan.run],
            "run_number": plan.run + 1,
            "runtime": plan.runtime,
            "proxy_profile": plan.profile,
            "driver_parameters": plan.driver.params,
        });

        let scenario = &config.runs[plan.run];

        let result = execute(plan, scenario, &paths)
            .and_then(|reports| {
                report["reports"] = reports;

                if let Some(spec) = scenario.udp_flow() {
                    let summary = report::udp_flow(
                        &report["reports"],
                        spec.datagrams,
                        plan.payload_bytes,
                        spec.bursts(),
                    )?;

                    report["summary"] = json!(summary);
                    return Ok(summary);
                }

                Metrics::read(&report["reports"], scenario)
            })
            .map_err(|error| format!("{error:#}"));

        if let Err(error) = &result {
            failures += 1;
            report["error"] = json!(error);
        }

        let text = serde_json::to_string_pretty(&report)?;
        fs::write(path, &text)?;
        println!("{text}");
        measurements.push(Measurement { file, result });
    }

    report::write(&dir, &config, &plans, &measurements)?;
    ensure!(failures == 0, "{failures} measurements failed");
    Ok(())
}
