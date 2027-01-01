//! Deploy prebuilt Linux binaries over SFTP and reuse SSH connections across attempts.
//! Install each package under a separate root from the network benchmark workspace.
//!
//! ```text
//! cargo install --path server --all-features --root target/net/server
//! cargo install --path loadgen --root target/net/loadgen
//! cargo install --path upstream --root target/net/upstream
//! ```
//!
//! The remote SSH account needs an executable home directory, SFTP and SSH exec support.
//! A POSIX shell with mkdir, rm and rmdir holds a private directory per SSH connection.
//! It removes the deployment on EOF even if the controller dies before shutdown.
//! Call `Deployment::shutdown` after the series to wait for cleanup and report failures.

mod host;
mod lease;
mod process;
mod retry;
mod ssh;
mod target;

use std::collections::{BTreeMap, BTreeSet};
use std::net::IpAddr;
use std::path::PathBuf;
use std::time::Duration;

use anyhow::{Context, Result, ensure};
use arctic_rt_bench_support::runtimes::tokio;
use arctic_rt_bench_support::runtimes::tokio::time::{sleep, timeout};
use common::probe::{Parameters, Snapshot};
use common::proto::{Command, Plan, Reports, Upstream, Workload};
use openssh::Error as SshError;
use serde::Deserialize;
use serde_json::{Value, to_string, to_value};

use self::host::Host;
pub use self::retry::TAG_STRIDE;
use self::retry::retry;
pub use self::ssh::SshConfig;
pub use self::target::{BuildTarget, Libc};

#[derive(Debug, Clone, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct Machine {
    pub ssh: String,
    pub ssh_port: Option<u16>,
    pub identity_file: Option<PathBuf>,
    pub ip: Option<IpAddr>,
}

#[derive(Debug, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct Machines {
    pub server: Machine,
    pub loadgen: Machine,
    pub upstream: Option<Machine>,
}

#[derive(Debug)]
pub struct Options {
    /// Prefer `<binaries>/<target>/<role>/bin` with `<binaries>/<role>/bin` for prebuilt binaries.
    pub binaries: PathBuf,
    pub ssh_config: SshConfig,
    /// Includes warmup, idle and UDP drain intervals.
    pub attempt_timeout: Duration,
}

impl Default for Options {
    fn default() -> Self {
        Self {
            binaries: PathBuf::from("target/net"),
            ssh_config: SshConfig::Disabled,
            attempt_timeout: Duration::from_secs(3600),
        }
    }
}

/// One executable needed by the series, before any files are uploaded.
#[derive(Debug)]
pub struct Build<'a> {
    pub package: &'static str,
    pub binary: &'static str,
    pub target: &'a BuildTarget,
}

#[derive(Debug)]
pub struct Deployment {
    binaries: PathBuf,
    server: Host,
    loadgen: Host,
    upstream: Option<Host>,
    attempt_timeout: Duration,
}

#[derive(Debug)]
struct Programs<'a> {
    server: &'static str,
    loadgen: &'static str,
    upstream: Option<&'a Upstream>,
}

fn programs(work: &Workload) -> Programs<'_> {
    let (server, loadgen, upstream) = match work {
        Workload::TcpEcho { upstream, .. } => ("tcp_echo", "tcp_echo", upstream.as_ref()),
        Workload::TcpChurn { upstream, .. } => ("tcp_echo", "tcp_churn", upstream.as_ref()),
        Workload::TcpIdle { .. } => ("tcp_echo", "tcp_idle", None),
        Workload::TcpSend(_) => ("tcp_send", "tcp_send", None),
        Workload::TcpBuffer { .. } => ("tcp_buffer", "tcp_echo", None),
        Workload::UdpEcho { .. } => ("udp_echo", "udp_echo", None),
        Workload::UdpFlow { .. } => ("udp_flow", "udp_flow", None),
        Workload::MultishotTcp { .. } => ("multishot", "tcp_echo", None),
        Workload::MultishotUdp { .. } => ("multishot", "udp_echo", None),
    };

    Programs {
        server,
        loadgen,
        upstream,
    }
}

#[derive(Debug)]
pub struct WorkerParams {
    pub role: &'static str,
    pub binary: &'static str,
    pub parameters: Value,
}

pub fn worker_parameters(work: &Workload) -> Result<Vec<WorkerParams>> {
    let names = programs(work);
    let (server, loadgen) = arguments(work)?;

    let mut workers = vec![
        WorkerParams {
            role: "server",
            binary: names.server,
            parameters: server,
        },
        WorkerParams {
            role: "loadgen",
            binary: names.loadgen,
            parameters: loadgen,
        },
    ];

    if let Some(upstream) = names.upstream {
        workers.push(WorkerParams {
            role: "upstream",
            binary: "tcp",
            parameters: to_value(upstream)?,
        });
    }

    Ok(workers)
}

fn arguments(work: &Workload) -> Result<(Value, Value)> {
    Ok(match work {
        Workload::TcpEcho {
            server, loadgen, ..
        } => (to_value(server)?, to_value(loadgen)?),
        Workload::TcpChurn {
            server, loadgen, ..
        } => (to_value(server)?, to_value(loadgen)?),
        Workload::TcpIdle {
            server, loadgen, ..
        } => (to_value(server)?, to_value(loadgen)?),
        Workload::TcpSend(load) => (to_value(load)?, to_value(load)?),
        Workload::TcpBuffer { server, loadgen } => (to_value(server)?, to_value(loadgen)?),
        Workload::UdpEcho { server, loadgen } => (to_value(server)?, to_value(loadgen)?),
        Workload::UdpFlow {
            server, loadgen, ..
        } => (to_value(server)?, to_value(loadgen)?),
        Workload::MultishotTcp { server, loadgen } => (to_value(server)?, to_value(loadgen)?),
        Workload::MultishotUdp { server, loadgen } => (to_value(server)?, to_value(loadgen)?),
    })
}

fn advance_udp_tag(plan: &mut Plan) {
    if let Workload::UdpFlow {
        server, loadgen, ..
    } = &mut plan.workload
    {
        let tag = server.flow.tag.wrapping_add(1) & 0x7fff_ffff;
        server.flow.tag = tag;
        loadgen.tag = tag;
    }
}

impl Deployment {
    pub async fn prepare(machines: &Machines, plans: &[Plan]) -> Result<Self> {
        Self::prepare_with(machines, plans, &Options::default()).await
    }

    pub async fn prepare_with(
        machines: &Machines,
        plans: &[Plan],
        options: &Options,
    ) -> Result<Self> {
        let mut deployment = Self::connect(machines, plans, options).await?;

        if let Err(error) = deployment.upload().await {
            let _ = deployment.shutdown().await;
            return Err(error);
        }

        Ok(deployment)
    }

    /// Defer unavailable machines until a plan needs them. Configuration errors are fatal.
    pub async fn connect(machines: &Machines, plans: &[Plan], options: &Options) -> Result<Self> {
        ensure!(!plans.is_empty(), "no plans to deploy");
        let mut servers = BTreeSet::new();
        let mut generators = BTreeSet::new();
        let mut needs_upstream = false;

        for plan in plans {
            let names = programs(&plan.workload);
            servers.insert(names.server);
            generators.insert(names.loadgen);
            needs_upstream |= names.upstream.is_some();
        }

        let upstream = async {
            if !needs_upstream {
                return Ok(None);
            }

            let machine = machines
                .upstream
                .as_ref()
                .context("missing upstream machine")?;

            let host = Host::connect(machine, options, "upstream", BTreeSet::from(["tcp"])).await?;
            Ok::<_, anyhow::Error>(Some(host))
        };

        let (server, loadgen, upstream) = tokio::join!(
            Host::connect(&machines.server, options, "server", servers),
            Host::connect(&machines.loadgen, options, "loadgen", generators),
            upstream,
        );

        match (server, loadgen, upstream) {
            (Ok(server), Ok(loadgen), Ok(upstream)) => Ok(Self {
                server,
                loadgen,
                upstream,
                binaries: options.binaries.clone(),
                attempt_timeout: options.attempt_timeout,
            }),
            (server, loadgen, upstream) => {
                let mut failure = None;

                let hosts = [
                    server.map(Some).context("server"),
                    loadgen.map(Some).context("loadgen"),
                    upstream.context("upstream"),
                ];

                for host in hosts {
                    match host {
                        Ok(Some(host)) => {
                            let _ = host.shutdown().await;
                        }
                        Ok(None) => {}
                        Err(error) => {
                            failure.get_or_insert(error);
                        }
                    }
                }

                Err(failure.context("incomplete deployment")?).context("deployment failed")
            }
        }
    }

    /// Build each reachable target before upload. Use execute_with for late targets.
    pub fn builds(&self) -> impl Iterator<Item = Build<'_>> {
        [&self.server, &self.loadgen]
            .into_iter()
            .chain(&self.upstream)
            .flat_map(Host::builds)
    }

    /// Reuse the SSH sessions opened during platform detection.
    pub async fn upload(&mut self) -> Result<()> {
        let upstream = async {
            if let Some(host) = &mut self.upstream {
                host.upload_all(&self.binaries).await?;
            }

            Ok(())
        };

        let (server, loadgen, upstream) = tokio::join!(
            self.server.upload_all(&self.binaries),
            self.loadgen.upload_all(&self.binaries),
            upstream,
        );

        server.and(loadgen).and(upstream)
    }

    /// Probe the data path rather than the SSH management network.
    pub async fn probe(&mut self, machines: &Machines) -> BTreeMap<&'static str, Snapshot> {
        let server = machines.server.ip;
        let loadgen = machines.loadgen.ip;

        let upstream = self
            .upstream
            .as_ref()
            .and(machines.upstream.as_ref())
            .and_then(|m| m.ip);

        let hosts = [
            (Some(&mut self.server), server, [loadgen, upstream]),
            (Some(&mut self.loadgen), loadgen, [server, None]),
            (self.upstream.as_mut(), upstream, [server, None]),
        ];

        for (host, local, peers) in hosts {
            let Some(host) = host else { continue };

            let params = Parameters {
                local,
                peers: peers.into_iter().flatten().collect(),
            };

            host.probe(&self.binaries, params).await;
        }

        self.take_snapshots()
    }

    /// Hosts first reached during an attempt are probed before their worker starts.
    pub fn take_snapshots(&mut self) -> BTreeMap<&'static str, Snapshot> {
        [&mut self.server, &mut self.loadgen]
            .into_iter()
            .chain(&mut self.upstream)
            .filter_map(Host::take_snapshot)
            .collect()
    }

    /// Run one attempt. Hosts remain connected after a worker error.
    pub async fn execute(&mut self, plan: &Plan) -> Result<Reports> {
        let mut plan = plan.clone();
        self.execute_with(&mut plan, async |_| Ok(())).await.1
    }

    /// Build deferred roles on first contact. Keep the final UDP tag even on failure.
    pub async fn execute_with(
        &mut self,
        plan: &mut Plan,
        mut build: impl AsyncFnMut(Build<'_>) -> Result<()>,
    ) -> (usize, Result<Reports>) {
        let label = plan.scenario.clone();

        retry(&label, async |index| {
            if index > 0 {
                advance_udp_tag(plan);
            }

            self.attempt(plan, &mut build)
                .await
                .with_context(|| format!("running {}", plan.scenario))
        })
        .await
    }

    async fn attempt(
        &mut self,
        plan: &Plan,
        build: &mut impl AsyncFnMut(Build<'_>) -> Result<()>,
    ) -> Result<Reports> {
        let root = &self.binaries;
        let server = self.server.prepare(root, build).await.context("server")?;
        let loadgen = self.loadgen.prepare(root, build).await.context("loadgen")?;
        let needs_upstream = programs(&plan.workload).upstream.is_some();

        let upstream = if needs_upstream {
            let host = self.upstream.as_mut().context("upstream not deployed")?;
            Some(host.prepare(root, build).await.context("upstream")?)
        } else {
            None
        };

        // A silent role can disconnect while we are waiting on a different SSH channel.
        let upstream_closed = async {
            match &upstream {
                Some(link) => link.closed().await,
                None => std::future::pending().await,
            }
        };

        let result = tokio::select! {
            result = timeout(self.attempt_timeout, self.run(plan)) => {
                result.context("attempt timed out").and_then(|r| r)
            }
            _ = server.closed() => Err(SshError::Disconnected).context("server"),
            _ = loadgen.closed() => Err(SshError::Disconnected).context("loadgen"),
            _ = upstream_closed => Err(SshError::Disconnected).context("upstream"),
        };

        if result.is_ok() {
            return result;
        }

        self.abort().await;

        if result.as_ref().is_err_and(retry::is_transport) {
            return result;
        }

        let result = self.server.check_session(result).await;
        let result = self.loadgen.check_session(result).await;

        if let Some(host) = self.upstream.as_ref().filter(|_| needs_upstream) {
            return host.check_session(result).await;
        }

        result
    }

    async fn abort(&mut self) {
        let upstream = async {
            if let Some(host) = &mut self.upstream {
                host.abort().await;
            }
        };

        tokio::join!(self.loadgen.abort(), self.server.abort(), upstream);
    }

    async fn run(&mut self, plan: &Plan) -> Result<Reports> {
        let names = programs(&plan.workload);
        let (server, loadgen) = arguments(&plan.workload)?;
        let server_args = to_string(&server)?;
        let loadgen_args = to_string(&loadgen)?;
        let threads = Some(plan.loadgen_threads);

        let upstream = if let Some(params) = names.upstream {
            let host = self.upstream.as_mut().context("upstream not deployed")?;
            let threads = plan.upstream_threads.unwrap_or(plan.loadgen_threads);

            let process = host
                .start("tcp", &to_string(params)?, Some(threads))
                .await?;

            process.ready().await.context("starting upstream")?;
            Some(process)
        } else {
            None
        };

        if let Workload::UdpFlow {
            server, drain_ms, ..
        } = &plan.workload
            && server.flow.is_sender
        {
            let receiver = self
                .loadgen
                .start(names.loadgen, &loadgen_args, threads)
                .await?;

            receiver.ready().await.context("starting UDP receiver")?;
            let sender = self.server.start(names.server, &server_args, None).await?;
            let server = sender.finish().await.context("UDP sender")?;
            sleep(Duration::from_millis(*drain_ms)).await;
            receiver.command(Command::Stop).await?;
            let loadgen = receiver.finish().await.context("UDP receiver")?;

            return Ok(Reports {
                server,
                loadgen,
                upstream: None,
            });
        }

        let server = self.server.start(names.server, &server_args, None).await?;
        server.ready().await.context("starting server")?;

        let loadgen = self
            .loadgen
            .start(names.loadgen, &loadgen_args, threads)
            .await?;

        if let Workload::TcpIdle { idle_ms, .. } = &plan.workload {
            loadgen.ready().await.context("opening idle connections")?;
            server.command(Command::StartIdle).await?;
            server.ready().await.context("starting idle measurement")?;
            sleep(Duration::from_millis(*idle_ms)).await;
            server.command(Command::StopIdle).await?;
            server.ready().await.context("stopping idle measurement")?;
            loadgen.command(Command::Wake).await?;
        }

        let loadgen = loadgen.finish().await.context("load generator")?;

        if let Workload::UdpFlow { drain_ms, .. } = &plan.workload {
            sleep(Duration::from_millis(*drain_ms)).await;
        }

        let is_finite = matches!(
            plan.workload,
            Workload::TcpSend(_) | Workload::TcpBuffer { .. }
        );

        if !is_finite {
            server.command(Command::Stop).await?;
        }

        let server = server.finish().await.context("server")?;

        let upstream = if let Some(process) = upstream {
            process.command(Command::Stop).await?;
            Some(process.finish().await.context("upstream")?)
        } else {
            None
        };

        Ok(Reports {
            server,
            loadgen,
            upstream,
        })
    }

    pub async fn shutdown(self) -> Result<()> {
        let upstream = async {
            if let Some(host) = self.upstream {
                host.shutdown().await?;
            }

            Ok(())
        };

        let (server, loadgen, upstream) =
            tokio::join!(self.server.shutdown(), self.loadgen.shutdown(), upstream);
        server.and(loadgen).and(upstream)
    }
}
