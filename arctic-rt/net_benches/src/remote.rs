use std::fs::File;
use std::io::{self, BufRead, BufReader, Write};
use std::path::Path;
use std::process::{Child, ChildStdout, Command, Stdio};

use anyhow::{Context, Result, ensure};
use serde_json::{Value, json};

use crate::scenario::{Role, Worker};

#[derive(Debug)]
pub struct Session {
    child: Child,
    output: BufReader<ChildStdout>,
    binary: &'static str,
    role: Role,
}

fn script(size: u64, params: &Value) -> String {
    // Keep stdin open after the upload to control the worker's lifetime.
    let params = params.to_string().replace('\'', "'\\''");
    format!(
        r#"set -eu
work=$(mktemp -d /tmp/arctic-net.XXXXXXXXXX)
trap 'rm -rf "$work"' EXIT
head -c {size} > "$work/worker"
test "$(wc -c < "$work/worker")" -eq {size}
chmod 700 "$work/worker"
"$work/worker" '{params}'"#
    )
}

impl Session {
    pub fn start(worker: &Worker<'_>, path: &Path) -> Result<Self> {
        let machine = worker.machine;
        let mut file = File::open(path)?;
        let size = file.metadata()?.len();
        let mut cmd = Command::new("ssh");

        cmd.args([
            "-T",
            "-oBatchMode=yes",
            "-oConnectTimeout=10",
            "-oServerAliveInterval=10",
            "-oServerAliveCountMax=3",
        ]);

        if let Some(port) = machine.ssh_port {
            cmd.arg("-p").arg(port.to_string());
        }

        if let Some(key) = &machine.identity_file {
            cmd.arg("-i").arg(key);
        }

        eprintln!("{} -> {}", worker.binary, machine.ssh);

        let mut child = cmd
            .arg("--")
            .arg(&machine.ssh)
            .arg(script(size, &worker.params))
            .stdin(Stdio::piped())
            .stdout(Stdio::piped())
            .spawn()
            .context("starting ssh")?;

        let stdout = child.stdout.take().context("missing SSH stdout")?;
        let output = BufReader::new(stdout);

        let mut session = Self {
            child,
            output,
            binary: worker.binary,
            role: worker.role,
        };

        let stdin = session.child.stdin.as_mut().context("missing SSH stdin")?;
        let sent = io::copy(&mut file, stdin).context("uploading worker")?;
        ensure!(sent == size, "binary changed during upload");
        Ok(session)
    }

    pub fn signal(&mut self, command: u8) -> Result<()> {
        let input = self.child.stdin.as_mut().context("missing SSH stdin")?;
        input.write_all(&[command])?;
        Ok(())
    }

    pub fn ready(&mut self) -> Result<()> {
        let mut line = String::new();
        self.output.read_line(&mut line)?;
        ensure!(line.trim() == "READY", "expected READY, received {line:?}");
        Ok(())
    }

    pub fn stop(mut self) -> Result<Value> {
        self.child.stdin.take();
        self.finish()
    }

    pub fn finish(mut self) -> Result<Value> {
        let report = serde_json::from_reader::<_, Value>(&mut self.output);
        let status = self.child.wait()?;
        ensure!(status.success(), "{} exited with {status}", self.binary);
        let report = report.with_context(|| format!("invalid report from {}", self.binary))?;
        Ok(json!({"role": self.role, "binary": self.binary, "metrics": report}))
    }
}

impl Drop for Session {
    fn drop(&mut self) {
        // If startup or load generation fails, EOF stops any running services.
        self.child.stdin.take();
        let _ = self.child.wait();
    }
}
