use std::cell::Cell;
use std::collections::{BTreeMap, BTreeSet};
use std::fmt::Write as _;
use std::fs::{self, DirBuilder, File};
use std::io::{self, BufRead, BufReader, Write};
use std::os::unix::fs::DirBuilderExt;
use std::path::{Path, PathBuf};
use std::process::{self, Child, ChildStdout, Command, Stdio};
use std::rc::Rc;
use std::thread;
use std::time::{Duration, SystemTime, UNIX_EPOCH};

use anyhow::{Context, Result, ensure};
use serde_json::{Value, json};

use crate::environment::PROBE;
use crate::scenario::{Machine, Plan, Role, Worker};

#[derive(Debug, Clone, Copy, PartialEq, Eq, PartialOrd, Ord)]
struct Destination<'a> {
    ssh: &'a str,
    port: Option<u16>,
    key: Option<&'a Path>,
}

impl<'a> From<&'a Machine> for Destination<'a> {
    fn from(machine: &'a Machine) -> Self {
        Self {
            ssh: &machine.ssh,
            port: machine.ssh_port,
            key: machine.identity_file.as_deref(),
        }
    }
}

// Keep the socket private and short enough for OpenSSH's temporary suffix.
#[derive(Debug)]
struct ControlSocket(PathBuf);

impl ControlSocket {
    fn new() -> Result<Self> {
        let nonce = SystemTime::now().duration_since(UNIX_EPOCH)?.as_nanos();
        let dir = format!("/tmp/arctic-ssh-{}-{nonce}", process::id());
        DirBuilder::new().mode(0o700).create(&dir)?;
        Ok(Self(PathBuf::from(dir)))
    }
}

impl Drop for ControlSocket {
    fn drop(&mut self) {
        let _ = fs::remove_dir_all(&self.0);
    }
}

#[derive(Debug)]
struct Connection {
    disconnected: Rc<Cell<bool>>,
    child: Child,
    output: BufReader<ChildStdout>,
}

impl Connection {
    fn open(
        destination: Destination<'_>,
        socket: &ControlSocket,
        disconnected: &Rc<Cell<bool>>,
        is_master: bool,
        body: &str,
        argument: &str,
    ) -> Result<Self> {
        let mut cmd = Command::new("ssh");
        cmd.arg("-S").arg(socket.0.join("mux"));

        if is_master {
            cmd.args(["-oControlMaster=yes", "-oControlPersist=no"]);
        } else {
            // Never silently fall back to a new transport with a stale remote directory.
            cmd.args(["-oControlMaster=no", "-oProxyCommand=false"]);
        }

        cmd.args([
            "-T",
            "-oBatchMode=yes",
            "-oConnectTimeout=10",
            "-oServerAliveInterval=10",
            "-oServerAliveCountMax=3",
        ]);

        if let Some(port) = destination.port {
            cmd.arg("-p").arg(port.to_string());
        }

        if let Some(key) = destination.key {
            cmd.arg("-i").arg(key);
        }

        // SSH passes the command to the login shell, which can be Fish rather than sh.
        let body = body.replace('\'', "'\\''");
        let argument = argument.replace('\'', "'\\''");

        let mut child = cmd
            .arg("--")
            .arg(destination.ssh)
            .arg(format!("sh -c '{body}' arctic-net '{argument}'"))
            .stdin(Stdio::piped())
            .stdout(Stdio::piped())
            .spawn()
            .context("starting ssh")?;

        let stdout = child.stdout.take().context("missing SSH stdout")?;
        let output = BufReader::new(stdout);

        Ok(Self {
            child,
            output,
            disconnected: Rc::clone(disconnected),
        })
    }

    fn line(&mut self) -> Result<String> {
        let mut line = String::new();

        if self.output.read_line(&mut line)? == 0 {
            let status = self.child.wait()?;
            anyhow::bail!("SSH closed stdout before replying ({status})");
        }

        Ok(line.trim_end().to_owned())
    }
}

impl Drop for Connection {
    fn drop(&mut self) {
        // EOF stops running services and releases the deployment on early returns too.
        self.child.stdin.take();

        // A service can lose its transport while the driver reports a data-plane error.
        // Record the SSH status even for sessions discarded during error propagation.
        if let Ok(status) = self.child.wait()
            && matches!(status.code(), Some(255) | None)
        {
            self.disconnected.set(true);
        }
    }
}

#[derive(Debug)]
struct Lease {
    connection: Connection,
    socket: ControlSocket,
    directory: String,
}

impl Lease {
    fn upload(
        destination: Destination<'_>,
        binaries: &BTreeSet<&str>,
        disconnected: &Rc<Cell<bool>>,
        paths: &BTreeMap<String, PathBuf>,
    ) -> Result<Self> {
        let mut files = Vec::new();

        let mut body = String::from(
            r#"set -eu
work=$(mktemp -d /tmp/arctic-net.XXXXXXXXXX)
trap 'rm -rf "$work"' EXIT
cd "$work"
put() {
    head -c "$2" > "$1"
    test "$(wc -c < "$1")" -eq "$2"
    chmod 700 "$1"
}
"#,
        );

        for &binary in binaries {
            let path = paths
                .get(binary)
                .with_context(|| format!("no artifact for {binary}"))?;

            let file = File::open(path)?;
            let size = file.metadata()?.len();
            writeln!(body, "put {binary} {size}")?;
            files.push((binary, file, size));
        }

        // Publish the directory only after every file has been verified. Keep it until EOF.
        body.push_str("echo \"$work\"\nread -r end || :");
        let socket = ControlSocket::new()?;
        let mut connection = Connection::open(destination, &socket, disconnected, true, &body, "")?;

        let stdin = connection
            .child
            .stdin
            .as_mut()
            .context("missing SSH stdin")?;

        for (binary, mut file, size) in files {
            eprintln!("Uploading {binary} ({size} bytes) -> {}", destination.ssh);

            let sent = io::copy(&mut file, stdin)
                .with_context(|| format!("uploading {binary} over SSH"))?;

            ensure!(sent == size, "{binary} changed during upload");
        }

        let directory = connection.line()?;

        let suffix = directory
            .strip_prefix("/tmp/arctic-net.")
            .context("unexpected deployment path")?;

        let is_valid = suffix.len() == 10 && suffix.bytes().all(|b| b.is_ascii_alphanumeric());
        ensure!(is_valid, "invalid deployment directory");

        Ok(Self {
            connection,
            socket,
            directory,
        })
    }
}

#[derive(Debug, Default)]
struct Host {
    binaries: BTreeSet<&'static str>,
    lease: Option<Lease>,
    disconnected: Rc<Cell<bool>>,
}

#[derive(Debug)]
pub struct Deployment<'a> {
    hosts: BTreeMap<Destination<'a>, Host>,
    paths: BTreeMap<String, PathBuf>,
}

impl<'a> Deployment<'a> {
    pub fn prepare(plans: &[Plan<'a>], paths: BTreeMap<String, PathBuf>) -> Result<Self> {
        let mut deployment = Self {
            hosts: BTreeMap::new(),
            paths,
        };

        let workers = plans.iter().flat_map(Plan::workers);

        for worker in workers {
            let host = deployment
                .hosts
                .entry(Destination::from(worker.machine))
                .or_default();
            host.binaries.extend([PROBE, worker.binary]);
        }

        let destinations: Vec<_> = deployment.hosts.keys().copied().collect();

        for destination in destinations {
            let result =
                deployment.retry(|deployment, _| deployment.connect(destination).map(|_| ()));

            if let Err(error) = result {
                let host = deployment
                    .hosts
                    .get(&destination)
                    .context("missing deployment")?;

                if !host.disconnected.get() {
                    return Err(error);
                }

                eprintln!("SSH unavailable, deferring deployment: {error:#}");
            }
        }

        Ok(deployment)
    }

    fn connect(&mut self, destination: Destination<'a>) -> Result<&Lease> {
        let host = self
            .hosts
            .get_mut(&destination)
            .context("missing deployment")?;

        if let Some(lease) = &mut host.lease
            && let Some(status) = lease.connection.child.try_wait()?
        {
            eprintln!(
                "SSH master for {} exited ({status}), reconnecting",
                destination.ssh
            );
            host.lease = None;
        }

        if host.lease.is_none() {
            host.disconnected.set(false);
            let lease = Lease::upload(destination, &host.binaries, &host.disconnected, &self.paths)
                .with_context(|| format!("deploying workers to {}", destination.ssh))?;

            host.lease = Some(lease);
        }

        host.lease.as_ref().context("missing SSH master")
    }

    pub fn retry<T>(&mut self, mut run: impl FnMut(&mut Self, usize) -> Result<T>) -> Result<T> {
        let mut delays = [1, 2, 4].into_iter();
        let mut attempt = 0;

        loop {
            for host in self.hosts.values() {
                host.disconnected.set(false);
            }

            let error = match run(self, attempt) {
                Ok(value) => return Ok(value),
                Err(error) => error,
            };

            // All channels have closed by now. Only replace the affected masters.
            let mut has_disconnect = false;

            for (destination, host) in &mut self.hosts {
                if host.disconnected.get() {
                    eprintln!("SSH disconnected: {}", destination.ssh);
                    host.lease = None;
                    has_disconnect = true;
                }
            }

            let Some(delay) = delays.next().filter(|_| has_disconnect) else {
                return Err(error);
            };

            attempt += 1;
            eprintln!("SSH retry {attempt} in {delay}s: {error:#}");
            thread::sleep(Duration::from_secs(delay));
        }
    }

    pub fn start(&mut self, worker: &Worker<'a>) -> Result<Session> {
        let destination = Destination::from(worker.machine);
        let lease = self.connect(destination)?;
        let body = format!("exec {}/{} \"$1\"", lease.directory, worker.binary);

        let connection = Connection::open(
            destination,
            &lease.socket,
            &lease.connection.disconnected,
            false,
            &body,
            &worker.params.to_string(),
        )?;

        Ok(Session {
            connection,
            binary: worker.binary,
            role: worker.role,
        })
    }
}

#[derive(Debug)]
pub struct Session {
    connection: Connection,
    binary: &'static str,
    role: Role,
}

impl Session {
    pub fn signal(&mut self, command: u8) -> Result<()> {
        let input = self
            .connection
            .child
            .stdin
            .as_mut()
            .context("missing SSH stdin")?;

        input.write_all(&[command])?;
        Ok(())
    }

    pub fn ready(&mut self) -> Result<()> {
        let line = self.connection.line()?;
        ensure!(line == "READY", "expected READY, received {line:?}");
        Ok(())
    }

    pub fn stop(mut self) -> Result<Value> {
        self.connection.child.stdin.take();
        self.finish()
    }

    pub fn finish(mut self) -> Result<Value> {
        let report = serde_json::from_reader::<_, Value>(&mut self.connection.output);
        let status = self.connection.child.wait()?;
        ensure!(status.success(), "{} exited with {status}", self.binary);
        let report = report.with_context(|| format!("invalid report from {}", self.binary))?;
        Ok(json!({"role": self.role, "binary": self.binary, "metrics": report}))
    }
}
