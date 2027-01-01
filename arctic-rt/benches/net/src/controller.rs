use std::collections::BTreeSet;
use std::fs;
use std::io::{self, Write};
use std::path::Path;
use std::time::{Duration, SystemTime, UNIX_EPOCH};

use anyhow::{Context, Result, bail, ensure};
use arctic_rt_bench_support::runtimes::tokio::{self, task};
use common::proto::{Plan, Reports, Runtime, Workload};
use indicatif::{ProgressBar, ProgressFinish, ProgressStyle};
use orchestrator::{Build, Deployment};

use crate::builder;
use crate::config::Config;
use crate::report::{self, Measurement, Series};
use crate::scenario::{Attempt, Schedule};
use crate::sysroot;

pub async fn run(
    config: Config,
    target_dir: &Path,
    output: &Path,
    show_progress: bool,
) -> Result<()> {
    let schedule = config.schedule()?;
    let options = config.options(target_dir)?;
    let plans = schedule.plans();

    let total = plans
        .len()
        .checked_mul(schedule.repetitions())
        .context("measurement count overflow")?;

    eprintln!(
        "Connecting to benchmark hosts for {} plans ({total} measurements)",
        plans.len()
    );

    let mut deployment = Deployment::connect(&config.machines, plans, &options).await?;

    let mut series: Vec<_> = plans
        .iter()
        .map(|plan| Series {
            plan,
            measurements: Vec::new(),
        })
        .collect();

    let features = server_features(plans);

    let builds = WorkerBuilds {
        config: &config,
        target_dir,
        features,
    };

    let mut directory = None;
    let interrupt = tokio::signal::ctrl_c();
    tokio::pin!(interrupt);

    let result = async {
        tokio::select! {
            result = builds.all(&deployment) => result?,
            signal = &mut interrupt => {
                signal?;
                bail!("interrupted");
            }
        }


        eprintln!("Uploading binaries");
        deployment.upload().await?;
        fs::create_dir_all(output)?;
        let timestamp = unix_ms()?;
        let dir = output.join(timestamp.to_string());
        fs::create_dir(&dir).with_context(|| format!("creating {}", dir.display()))?;

        eprintln!("Results: {}", dir.display());

        eprintln!("Collecting worker environment");
        let snapshots = deployment.probe(&config.machines).await;
        let environment = report::Environment::new(timestamp, deployment.builds(), snapshots);
        write_environment(&dir, &environment, plans)?;

        let (dir, environment) = directory.insert((dir, environment));

        let progress = measurement_progress(total, show_progress)?;

        tokio::select! {
            result = execute(&mut deployment, &schedule, &mut series, dir, &builds, environment, &progress) => result,
            signal = &mut interrupt => {
                signal?;
                bail!("interrupted");
            }
        }
    }
    .await;

    let cleanup = deployment
        .shutdown()
        .await
        .context("shutting down deployment");

    if let Some((dir, environment)) = directory {
        report::write(
            &dir,
            &series,
            schedule.groups(),
            schedule.repetitions(),
            &environment,
        )
        .with_context(|| format!("writing results to {}", dir.display()))?;
    }

    if let Err(error) = cleanup {
        if result.is_ok() {
            return Err(error);
        }

        eprintln!("{error:#}");
    }

    result
}

#[derive(Debug)]
struct WorkerBuilds<'a> {
    config: &'a Config,
    target_dir: &'a Path,
    features: Vec<&'static str>,
}

impl WorkerBuilds<'_> {
    async fn all(&self, deployment: &Deployment) -> Result<()> {
        for item in deployment.builds() {
            self.build(item).await?;
        }

        Ok(())
    }

    async fn build(&self, item: Build<'_>) -> Result<()> {
        let package = item.package;
        let binary = item.binary;
        let triple = item.target.triple.clone();
        let configured = self.config.sysroot(&item, self.target_dir)?;
        let version = item.target.libc_version.clone();

        let features = if package == "server" {
            self.features.clone()
        } else {
            Vec::new()
        };

        // Keep SSH responsive while generating link inputs and running Cargo.
        task::spawn_blocking(move || {
            let root = match configured {
                Some(path) => path,
                None => sysroot::prepare(&triple, version.as_deref())?,
            };

            eprintln!(
                "Building {package}/{binary} for {triple} using {}",
                root.display()
            );

            builder::build_with_features(package, binary, &triple, &root, &features)
        })
        .await
        .context("joining Cargo build")??;

        Ok(())
    }
}

fn server_features(plans: &[Plan]) -> Vec<&'static str> {
    let mut features = BTreeSet::new();

    for plan in plans {
        features.insert(match plan.server_runtime() {
            Runtime::Arctic => "arctic-rt",
            Runtime::Tokio => "tokio",
            Runtime::TokioUring => "tokio-uring",
            Runtime::Monoio => "monoio",
            Runtime::Glommio => "glommio",
            Runtime::Compio => "compio",
            Runtime::Smol => "smol",
        });
    }

    features.into_iter().collect()
}

fn unix_ms() -> Result<u128> {
    Ok(SystemTime::now().duration_since(UNIX_EPOCH)?.as_millis())
}

fn write_environment(dir: &Path, environment: &report::Environment, plans: &[Plan]) -> Result<()> {
    let path = dir.join("environment.json");
    let context = environment.context(plans.iter());
    let temporary = path.with_extension("json.tmp");

    fs::write(&temporary, serde_json::to_vec_pretty(&context)?)
        .and_then(|()| fs::rename(&temporary, &path))
        .with_context(|| format!("writing {}", path.display()))
}

fn measurement_progress(total: usize, show_progress: bool) -> Result<ProgressBar> {
    if !show_progress {
        return Ok(ProgressBar::hidden());
    }

    let style = ProgressStyle::with_template(
        "{spinner:.cyan} {elapsed_precise} [{bar:18.cyan/blue}] {pos}/{len} ETA {eta_precise} {wide_msg}",
    )?;

    let bar = ProgressBar::new(total.try_into()?)
        .with_style(style)
        .with_finish(ProgressFinish::AndClear);

    if !bar.is_hidden() {
        bar.enable_steady_tick(Duration::from_millis(125));
    }

    Ok(bar)
}

async fn execute(
    deployment: &mut Deployment,
    schedule: &Schedule,
    series: &mut [Series<'_>],
    dir: &Path,
    builds: &WorkerBuilds<'_>,
    environment: &mut report::Environment,
    progress: &ProgressBar,
) -> Result<()> {
    let mut failures = 0;
    let attempts = schedule.attempts().enumerate();
    let mut stdout = Some(io::stdout());

    for (index, mut attempt) in attempts {
        let order = index + 1;
        let repetition = attempt.repetition + 1;
        let name = &attempt.plan.scenario;

        let message = format!(
            "{name} · {:?} · plan {} · repetition {repetition}/{} · {failures} failed",
            attempt.plan.server_runtime(),
            attempt.plan_index + 1,
            schedule.repetitions(),
        );

        if progress.is_hidden() {
            eprintln!("{order}: {message}");
        } else {
            progress.set_message(message);
        }

        let started = unix_ms()?;
        let (retries, outcome) = deployment
            .execute_with(&mut attempt.plan, async |item| builds.build(item).await)
            .await;

        let measurement = measure(&attempt, order, started, retries, outcome);
        let snapshots = deployment.take_snapshots();
        let has_changes = environment.update(deployment.builds(), snapshots);

        let json = report::write_measurement(
            dir,
            attempt.plan_index + 1,
            &attempt.plan,
            &measurement,
            schedule.repetitions(),
            environment,
        )?;

        // A closed output pipe must not interrupt a long benchmark run.
        if let Some(output) = &mut stdout
            && let Err(error) = progress.suspend(|| output.write_all(&json))
        {
            progress.suspend(|| eprintln!("Disabling JSON output on stdout: {error}"));
            stdout = None;
        }

        if let Err(message) = &measurement.result {
            failures += 1;
            progress.suspend(|| eprintln!("{}: {message}", attempt.plan.scenario));
        }

        let group = series
            .get_mut(attempt.plan_index)
            .context("unknown plan index")?;

        group.measurements.push(measurement);
        progress.inc(1);

        if has_changes {
            write_environment(dir, environment, schedule.plans())?;
        }
    }

    progress.finish_and_clear();

    eprintln!(
        "Completed {} measurements, {failures} failed",
        progress.position()
    );

    ensure!(failures == 0, "{failures} measurements failed");
    Ok(())
}

fn measure(
    attempt: &Attempt,
    execution_order: usize,
    started_unix_ms: u128,
    ssh_retries: usize,
    outcome: Result<Reports>,
) -> Measurement {
    let (reports, result) = match outcome {
        Ok(reports) => {
            let result = report::metrics(&attempt.plan, &reports);
            (Some(reports), result)
        }
        Err(error) => (None, Err(error)),
    };

    Measurement {
        repetition: attempt.repetition + 1,
        execution_order,
        started_unix_ms,
        ssh_retries,
        udp_tag: match &attempt.plan.workload {
            Workload::UdpFlow { server, .. } => Some(server.flow.tag),
            _ => None,
        },
        reports,
        result: result.map_err(|error| format!("{error:#}")),
    }
}

////////////////////////////////////////////////////////////////////////////////

#[cfg(test)]
mod tests {
    use std::env;
    use std::net::SocketAddr;
    use std::path::Path;

    use anyhow::{Context, Result, anyhow};
    use arctic_rt_bench_support::runtimes::tokio;
    use common::proto::{
        BufferMode, BufferServer, EchoLoad, Reports, Runtime, WorkerReport, Workload,
    };
    use serde_json::json;

    use crate::builder;
    use crate::config::Config;
    use crate::fixtures::{plan, udp_send};
    use crate::scenario::Attempt;

    use super::{measure, measurement_progress, run, server_features};

    #[test]
    fn progress_counts_measurements_without_terminal_output() -> Result<()> {
        let hidden = measurement_progress(3, false)?;
        assert!(hidden.is_hidden());
        hidden.inc(1);
        hidden.finish_and_clear();
        assert_eq!(hidden.position(), 1);

        let bar = measurement_progress(6, true)?;
        assert_eq!(bar.length(), Some(6));
        bar.finish_and_clear();
        Ok(())
    }

    #[test]
    fn collects_only_requested_runtimes_and_feature_dependencies() {
        let address = SocketAddr::from(([127, 0, 0, 1], 9002));
        let fixed = Workload::TcpBuffer {
            server: BufferServer {
                address,
                connections: 1,
                buffer_bytes: 128,
                mode: BufferMode::Fixed,
            },
            loadgen: EchoLoad {
                address,
                connections: 1,
                requests_per_connection: 4,
                payload_bytes: 64,
                warmup_ms: 0,
                streaming_echo: false,
                traffic: None,
            },
        };

        let plans = [
            udp_send(Runtime::TokioUring, 1, 0),
            udp_send(Runtime::Tokio, 1, 0),
            plan(1, "tcp_fixed_buffers", fixed),
        ];

        let features = server_features(&plans);
        assert_eq!(features, ["arctic-rt", "tokio", "tokio-uring"]);
    }

    #[test]
    fn keeps_raw_reports_and_errors_separate() -> Result<()> {
        let attempt = Attempt {
            plan_index: 0,
            repetition: 0,
            plan: udp_send(Runtime::Tokio, 1, 0),
        };

        let reports = Reports {
            server: WorkerReport(json!({"sent": 32, "send_s": 1.})),
            loadgen: WorkerReport(json!({"received": 32, "receive_s": 1.})),
            upstream: None,
        };

        let sample = measure(&attempt, 2, 42, 1, Ok(reports));
        assert_eq!(sample.repetition, 1);
        assert_eq!(sample.execution_order, 2);
        assert_eq!(sample.started_unix_ms, 42);
        assert_eq!(sample.ssh_retries, 1);
        assert!(sample.udp_tag.is_some());

        assert_eq!(
            sample.reports.context("missing reports")?.server.0["sent"],
            32
        );

        assert!(sample.result.is_ok());

        let failed = measure(&attempt, 3, 43, 3, Err(anyhow!("connection lost")));
        assert!(failed.reports.is_none());
        assert_eq!(failed.ssh_retries, 3);

        assert_eq!(
            failed.result.expect_err("execution failed"),
            "connection lost"
        );

        Ok(())
    }

    #[tokio::test]
    #[ignore = "requires BENCH_CONFIG and BENCH_OUTPUT and deploys real binaries over SSH"]
    async fn end_to_end() -> Result<()> {
        let config = Config::read(Path::new(&env::var("BENCH_CONFIG")?))?;
        let output = env::var("BENCH_OUTPUT")?;
        run(config, &builder::target_dir()?, Path::new(&output), false).await
    }
}
