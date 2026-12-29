mod environment;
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

use crate::environment::{Environment, PROBE};
use crate::remote::Deployment;
use crate::report::{Measurement, Metrics};
use crate::scenario::{Config, Feature, Plan, Scenario};

fn build(plans: &[Plan<'_>]) -> Result<BTreeMap<String, PathBuf>> {
    let mut binaries = BTreeSet::from([PROBE]);

    let workers = plans.iter().flat_map(Plan::workers);
    binaries.extend(workers.map(|worker| worker.binary));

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

fn execute<'a>(
    plan: &Plan<'a>,
    scenario: &Scenario,
    deployment: &mut Deployment<'a>,
) -> Result<Value> {
    let mut services = Vec::new();

    for worker in &plan.services {
        let mut service = deployment.start(worker)?;

        service
            .ready()
            .with_context(|| format!("starting {}", worker.binary))?;

        services.push(service);
    }

    let mut driver = deployment.start(&plan.driver)?;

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

    let driver = driver.finish();

    let is_finite = matches!(plan.feature, Some(Feature::Send(_) | Feature::Buffer(_)));

    if is_finite {
        let server = services.pop().context("missing TCP server")?;

        // These workers report after completing all streams, not on SSH EOF.
        let report = if driver.is_ok() {
            server.finish()
        } else {
            server.stop()
        };

        if let Ok(report) = &report
            && let Some(error) = report["metrics"]["error"].as_str()
        {
            anyhow::bail!("TCP server: {error}");
        }

        return Ok(json!([driver?, report?]));
    }

    let mut reports = vec![driver?];

    if let Some(spec) = scenario.udp_flow() {
        // UDP has no EOF. Leave the receiver running for packets still in flight.
        thread::sleep(Duration::from_millis(spec.drain_ms));
    }

    while let Some(service) = services.pop() {
        reports.push(service.stop()?);
    }

    exclude_warmup(&mut reports)?;
    Ok(Value::Array(reports))
}

fn exclude_warmup(reports: &mut [Value]) -> Result<()> {
    let (driver, services) = reports.split_first_mut().context("missing driver")?;

    let Some(count) = driver["metrics"]["warmup_connections"].as_u64() else {
        return Ok(());
    };

    if count == 0 {
        return Ok(());
    }

    // Churn uses new connections for both phases. Only the driver knows the boundary.
    for service in services {
        let metrics = &mut service["metrics"];

        for key in ["accepted", "resets"] {
            if key == "resets" && metrics.get(key).is_none() {
                continue;
            }

            let total = metrics[key]
                .as_u64()
                .with_context(|| format!("missing {key}"))?;

            let measured = total
                .checked_sub(count)
                .with_context(|| format!("{key} below warmup count"))?;

            metrics[format!("total_{key}")] = json!(total);
            metrics[key] = json!(measured);
        }
    }

    Ok(())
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
    let mut plans = config.plans()?;
    let paths = build(&plans)?;
    let mut deployment = Deployment::prepare(&plans, paths)?;
    let timestamp = SystemTime::now().duration_since(UNIX_EPOCH)?.as_millis();
    let dir = root.join(timestamp.to_string());
    fs::create_dir_all(&dir)?;

    let environment = Environment::collect(&plans, &config, &mut deployment, timestamp);
    let repetitions = config.repetitions();
    let order = scenario::schedule(&plans, repetitions);
    let mut failures = 0;

    let mut measurements: Vec<_> = plans
        .iter()
        .map(|_| Vec::with_capacity(repetitions))
        .collect();

    for (step, (i, round)) in order.iter().copied().enumerate() {
        let plan = &mut plans[i];
        let scenario = &config.runs[plan.run];

        if round > 0 && scenario.udp_flow().is_some() {
            plan.advance_udp_tag()?;
        }

        let file = if round == 0 {
            format!("{:03}.json", i + 1)
        } else {
            format!("{:03}-r{:02}.json", i + 1, round + 1)
        };

        let path = dir.join(&file);

        let workload = match (plan.idle_ms, plan.feature) {
            (Some(ms), _) => format!("idle for {ms} ms"),
            (_, Some(mode)) => format!("{} {} B", mode.name(), plan.payload_bytes),
            _ if scenario.udp_flow().is_some() => format!("UDP {} B", plan.payload_bytes),
            _ => format!("{:?} {} B", plan.profile, plan.payload_bytes),
        };

        let level = if scenario.udp_flow().is_some() {
            let rate = match plan.rate_pps {
                0 => "unlimited".to_owned(),
                pps => format!("{pps} pps"),
            };

            format!("streams={} rate={rate}", plan.concurrency)
        } else {
            format!("concurrency={}", plan.concurrency)
        };

        eprintln!(
            "{}/{} round {}/{repetitions} {:?} {workload} {level} -> {}",
            step + 1,
            order.len(),
            round + 1,
            plan.runtime,
            path.display()
        );

        let started = SystemTime::now().duration_since(UNIX_EPOCH)?.as_millis();

        let mut report = json!({
            "context": environment.measurement(plan, scenario),
            "started_unix_ms": started,
            "repetition": round + 1,
            "repetitions": repetitions,
            "loadgen_threads": config.loadgen_threads(),
            "warmup_ms": config.warmup_ms(),
            "execution_order": step + 1,
            "run": scenario.settings(plan)?,
            "concurrency": plan.concurrency,
            "run_number": plan.run + 1,
            "runtime": plan.runtime,
            "runtime_version": environment.runtime_version(plan.runtime),
            "proxy_profile": plan.profile,
            "driver_parameters": plan.driver.params,
        });

        if let Some(feature) = plan.feature {
            report["operation"] = json!(feature.name());

            if let Feature::Send(mode) = feature {
                report["send_mode"] = json!(mode);
            }
        }

        let result = deployment.retry(|deployment, retry| {
            if retry > 0 && scenario.udp_flow().is_some() {
                plan.advance_udp_tag()?;
                report["context"] = environment.measurement(plan, scenario);
                report["driver_parameters"] = plan.driver.params.clone();
            }

            report["ssh_retries"] = retry.into();
            execute(plan, scenario, deployment)
        });

        let result = result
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

                if matches!(plan.feature, Some(Feature::Buffer(_))) {
                    report::validate_buffers(&report["reports"], plan.payload_bytes)?;
                }

                let metrics = Metrics::read(&report["reports"], scenario)?;

                if plan.feature.is_some() {
                    report["summary"] = json!(metrics);
                }

                Ok(metrics)
            })
            .map_err(|error| format!("{error:#}"));

        if let Err(error) = &result {
            failures += 1;
            report["error"] = json!(error);
        }

        let text = serde_json::to_string_pretty(&report)?;
        fs::write(path, &text)?;
        println!("{text}");
        let samples = report::socket_samples(&report["reports"]);

        let server = &report["reports"][1]["metrics"];
        let counters = server.get("submissions").map(|_| server.clone());

        measurements[i].push(Measurement {
            counters,
            file,
            result,
            samples,
        });
    }

    drop(deployment);
    report::write(&dir, &config, &plans, &measurements, &environment)?;
    ensure!(failures == 0, "{failures} measurements failed");
    Ok(())
}
