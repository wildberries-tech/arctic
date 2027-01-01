use std::collections::BTreeSet;
use std::fmt;
use std::path::Path;
use std::sync::Arc;
use std::time::Duration;

use anyhow::{Context, Result, ensure};
use arctic_rt_bench_support::runtimes::tokio::fs::File;
use arctic_rt_bench_support::runtimes::tokio::io::{self, AsyncReadExt};
use arctic_rt_bench_support::runtimes::tokio::sync::watch;
use arctic_rt_bench_support::runtimes::tokio::time::timeout;
use common::probe::{Parameters, Snapshot};
use openssh::{Error as SshError, Session};
use openssh_sftp_client::metadata::Permissions;
use openssh_sftp_client::{Sftp, SftpOptions};

use crate::lease::Lease;
use crate::process::Process;
use crate::retry::{is_transport, retry};
use crate::ssh::{self, SshConfig};
use crate::{Build, BuildTarget, Machine, Options};

struct Connection {
    session: Arc<Session>,
    sftp: Sftp,
    lease: Lease,
    lifetime: watch::Sender<()>,
    uploaded: BTreeSet<&'static str>,
}

impl Connection {
    async fn open(
        machine: &Machine,
        config: &SshConfig,
        names: &BTreeSet<&str>,
    ) -> Result<(Self, BuildTarget)> {
        let (lifetime, receiver) = watch::channel(());
        let session = Arc::new(ssh::connect(machine, config).await?);
        let sftp =
            Sftp::from_clonable_session(Arc::clone(&session), SftpOptions::default()).await?;

        let target = BuildTarget::detect(&sftp)
            .await
            .context("detecting build target")?;

        let lease = Lease::open(&session, names, receiver).await?;

        let connection = Self {
            session,
            sftp,
            lease,
            lifetime,
            uploaded: BTreeSet::new(),
        };

        Ok((connection, target))
    }
}

pub(crate) struct Host {
    machine: Machine,
    config: SshConfig,
    connection: Option<Connection>,
    role: &'static str,
    target: Option<BuildTarget>,
    needs_build: bool,
    deferred_probe: Option<Parameters>,
    snapshot: Option<Snapshot>,
    names: BTreeSet<&'static str>,

    active: Option<Process>,
}

impl fmt::Debug for Host {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("Host")
            .field("role", &self.role)
            .field("names", &self.names)
            .finish_non_exhaustive()
    }
}

impl Host {
    pub(crate) async fn connect(
        machine: &Machine,
        options: &Options,
        role: &'static str,
        names: BTreeSet<&'static str>,
    ) -> Result<Self> {
        let mut host = Self {
            machine: machine.clone(),
            config: options.ssh_config.clone(),
            connection: None,
            role,
            target: None,
            needs_build: false,
            deferred_probe: None,
            snapshot: None,
            names,

            active: None,
        };

        let (_, result) = retry(role, async |_| host.ensure_connected().await).await;

        if let Err(error) = result {
            if !is_transport(&error) {
                return Err(error);
            }

            eprintln!("{role} offline, deferring platform detection and build: {error:#}");
            host.needs_build = true;
        }

        Ok(host)
    }

    async fn ensure_connected(&mut self) -> Result<()> {
        if let Some(link) = &self.connection
            && !link.lifetime.is_closed()
        {
            return Ok(());
        }

        self.connection = None;
        let connect = Connection::open(&self.machine, &self.config, &self.names);

        let (link, target) = timeout(Duration::from_secs(30), connect)
            .await
            .context(SshError::Connect(io::ErrorKind::TimedOut.into()))??;

        if let Some(previous) = &self.target {
            ensure!(
                previous.triple == target.triple,
                "{} target changed from {} to {}",
                self.role,
                previous.triple,
                target.triple
            );

            eprintln!("{}: SSH reconnected, restoring binaries", self.role);
        }

        self.target = Some(target);
        self.connection = Some(link);
        Ok(())
    }

    pub(crate) fn builds(&self) -> impl Iterator<Item = Build<'_>> {
        self.target.iter().flat_map(move |target| {
            self.names.iter().map(move |&binary| Build {
                package: self.role,
                binary,
                target,
            })
        })
    }

    pub(crate) async fn upload_all(&mut self, root: &Path) -> Result<()> {
        if self.target.is_none() {
            return Ok(());
        }

        let role = self.role;
        let (_, result) = retry(role, async |_| self.restore(root).await).await;

        match result {
            Err(error) if is_transport(&error) => {
                eprintln!("{role} offline, deferring upload: {error:#}");
                Ok(())
            }
            result => result,
        }
    }

    pub(crate) async fn prepare(
        &mut self,
        root: &Path,
        build: &mut impl AsyncFnMut(Build<'_>) -> Result<()>,
    ) -> Result<watch::Sender<()>> {
        self.ensure_connected().await?;

        if self.needs_build {
            for item in self.builds() {
                build(item).await?;
            }

            self.needs_build = false;
        }

        self.restore(root).await?;

        if let Some(params) = self.deferred_probe.take() {
            match self.probe_once(&params.argument()?).await {
                Ok(snapshot) => self.snapshot = Some(snapshot),
                Err(error) if is_transport(&error) => {
                    self.deferred_probe = Some(params);
                    return Err(error);
                }
                Err(error) => eprintln!("{} environment unavailable: {error:#}", self.role),
            }
        }

        let link = self.connection.as_ref().context("missing SSH session")?;
        Ok(link.lifetime.clone())
    }

    async fn restore(&mut self, root: &Path) -> Result<()> {
        self.ensure_connected().await?;
        let link = self.connection.as_ref().context("missing SSH session")?;

        if link.uploaded == self.names {
            return Ok(());
        }

        let target = self.target.as_ref().context("missing build target")?;
        let target = root.join(&target.triple);
        let base = if target.is_dir() {
            target.as_path()
        } else {
            root
        };
        let dir = base.join(self.role).join("bin");
        let pending: Vec<_> = self.names.difference(&link.uploaded).copied().collect();

        for name in pending {
            let path = dir.join(name);

            if let Err(error) = self.upload(&path, name).await {
                let result = self.check_session::<()>(Err(error)).await;

                if result.as_ref().is_err_and(is_transport) {
                    self.connection = None;
                }

                return result.with_context(|| format!("uploading {}", path.display()));
            }
        }

        Ok(())
    }

    async fn upload(&mut self, path: &Path, name: &'static str) -> Result<()> {
        let link = self.connection.as_mut().context("missing SSH session")?;
        let mut source = File::open(path).await?;
        let remote = format!("{}/{name}", link.lease.directory);

        let mut file = link
            .sftp
            .options()
            .write(true)
            .create_new(true)
            .open(remote)
            .await?;

        file.set_permissions(Permissions::from(0o700)).await?;
        let mut buffer = vec![0; 256 * 1024];

        loop {
            let count = source.read(&mut buffer).await?;

            if count == 0 {
                break;
            }

            file.write_all(&buffer[..count]).await?;
        }

        file.close().await?;
        link.uploaded.insert(name);
        Ok(())
    }

    pub(crate) async fn probe(&mut self, root: &Path, params: Parameters) {
        let role = self.role;

        let is_deployed = self
            .connection
            .as_ref()
            .is_some_and(|link| link.uploaded == self.names);

        if !is_deployed {
            self.deferred_probe = Some(params);
            return;
        }

        let (_, result) = retry(role, async |_| {
            self.restore(root).await?;
            self.probe_once(&params.argument()?).await
        })
        .await;

        match result {
            Ok(snapshot) => self.snapshot = Some(snapshot),
            Err(error) => {
                if is_transport(&error) {
                    self.deferred_probe = Some(params);
                }

                eprintln!("{role} environment unavailable: {error:#}");
            }
        }
    }

    async fn probe_once(&mut self, args: &str) -> Result<Snapshot> {
        let name = *self.names.first().context("no deployed worker")?;

        let collect = async {
            let process = self.start(name, args, Some(1)).await?;
            let report = process.finish().await?;
            Ok(serde_json::from_value(report.0)?)
        };

        let result = timeout(Duration::from_secs(15), collect).await;
        self.abort().await;

        let result = result
            .context("environment probe timed out")
            .and_then(|r| r);

        self.check_session(result).await
    }

    pub(crate) fn take_snapshot(&mut self) -> Option<(&'static str, Snapshot)> {
        self.snapshot.take().map(|snapshot| (self.role, snapshot))
    }

    pub(crate) async fn check_session<T>(&self, result: Result<T>) -> Result<T> {
        if let Some(link) = &self.connection
            && (link.lifetime.is_closed() || link.session.check().await.is_err())
        {
            return result.context(SshError::Disconnected);
        }

        result
    }

    pub(crate) async fn start(
        &mut self,
        name: &'static str,
        args: &str,
        threads: Option<usize>,
    ) -> Result<&mut Process> {
        self.abort().await;
        let link = self.connection.as_ref().context("missing SSH session")?;
        ensure!(link.uploaded.contains(name), "{name} was not deployed");
        let request = invocation(&link.lease.directory, name, args, threads);
        let process = Process::spawn(&link.session, request, name).await?;
        Ok(self.active.insert(process))
    }

    pub(crate) async fn abort(&mut self) {
        if let (Some(process), Some(link)) = (self.active.take(), &self.connection) {
            process.abort(&link.lease.directory).await;
        }
    }

    pub(crate) async fn shutdown(mut self) -> Result<()> {
        self.abort().await;

        let Some(link) = self.connection else {
            return Ok(());
        };

        let close = link.sftp.close().await.context("closing SFTP");
        let result = link.lease.release().await.context("removing deployment");

        let session = Arc::try_unwrap(link.session)
            .map_err(|_| anyhow::anyhow!("SSH session still in use"))?;

        let disconnect = session.close().await.context("disconnecting SSH");
        result.and(close).and(disconnect)
    }
}

// SSH exec takes a single string. Replace the login shell so the worker is a direct child of sshd.
fn invocation(directory: &str, name: &str, args: &str, threads: Option<usize>) -> String {
    let env = threads
        .map(|n| format!("TOKIO_WORKER_THREADS={n} "))
        .unwrap_or_default();

    let args = args.replace('\'', "'\\''");
    format!("{env}exec ./{directory}/{name} '{args}'")
}

////////////////////////////////////////////////////////////////////////////////

#[cfg(test)]
mod tests {
    use super::invocation;

    #[test]
    fn passes_one_argument_and_replaces_shell() {
        let request = invocation("test", "tcp", "a'b", Some(2));

        assert_eq!(request, "TOKIO_WORKER_THREADS=2 exec ./test/tcp 'a'\\''b'");

        assert_eq!(
            invocation("test", "tcp", "{}", None),
            "exec ./test/tcp '{}'"
        );
    }
}
