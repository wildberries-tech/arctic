use std::collections::{BTreeMap, BTreeSet};
use std::fmt::Write as _;
use std::fs::File;
use std::io::{self, BufRead, BufReader, Write};
use std::path::{Path, PathBuf};
use std::process::{Child, ChildStdout, Command, Stdio};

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

#[derive(Debug)]
struct Connection {
    child: Child,
    output: BufReader<ChildStdout>,
}

impl Connection {
    fn open(destination: Destination<'_>, body: &str, argument: &str) -> Result<Self> {
        let mut cmd = Command::new("ssh");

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
        Ok(Self { child, output })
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
        let _ = self.child.wait();
    }
}

#[derive(Debug)]
struct Lease {
    connection: Connection,
    directory: String,
}

impl Lease {
    fn upload(
        destination: Destination<'_>,
        binaries: BTreeSet<&str>,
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

        for binary in binaries {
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
        let mut connection = Connection::open(destination, &body, "")?;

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
            directory,
        })
    }
}

#[derive(Debug)]
pub struct Deployment<'a> {
    leases: BTreeMap<Destination<'a>, Lease>,
}

impl<'a> Deployment<'a> {
    pub fn prepare(plans: &[Plan<'a>], paths: &BTreeMap<String, PathBuf>) -> Result<Self> {
        let mut hosts = BTreeMap::new();
        let workers = plans.iter().flat_map(Plan::workers);

        for worker in workers {
            let binaries = hosts
                .entry(Destination::from(worker.machine))
                .or_insert_with(|| BTreeSet::from([PROBE]));

            binaries.insert(worker.binary);
        }

        let mut leases = BTreeMap::new();

        for (destination, binaries) in hosts {
            let lease = Lease::upload(destination, binaries, paths)
                .with_context(|| format!("deploying workers to {}", destination.ssh))?;

            leases.insert(destination, lease);
        }

        Ok(Self { leases })
    }

    pub fn start(&mut self, worker: &Worker<'a>) -> Result<Session> {
        let destination = Destination::from(worker.machine);

        let lease = self
            .leases
            .get_mut(&destination)
            .context("missing deployment")?;

        if let Some(status) = lease.connection.child.try_wait()? {
            anyhow::bail!(
                "deployment SSH session ended for {:?} ({status})",
                worker.role
            );
        }

        let body = format!("exec {}/{} \"$1\"", lease.directory, worker.binary);
        let connection = Connection::open(destination, &body, &worker.params.to_string())?;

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
