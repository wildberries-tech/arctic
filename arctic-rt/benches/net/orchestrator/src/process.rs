use std::sync::Arc;
use std::time::Duration;

use anyhow::{Context, Result, ensure};
use arctic_rt_bench_support::runtimes::tokio;
use common::proto::{Command, Event, WorkerReport};
use openssh::{Child, ChildStdin, ChildStdout, Session, Stdio};
use tokio::io::{AsyncBufRead, AsyncBufReadExt, AsyncRead, AsyncReadExt, AsyncWriteExt, BufReader};
use tokio::task::JoinHandle;
use tokio::time::timeout;

const STDERR_LIMIT: usize = 16 * 1024;
const EVENT_LIMIT: u64 = 16 * 1024 * 1024;

#[derive(Debug)]
pub(crate) struct Process {
    child: Option<Child<Arc<Session>>>,
    stdout: BufReader<ChildStdout>,
    stderr: JoinHandle<Result<Vec<u8>>>,
    name: &'static str,
}

impl Process {
    pub(crate) async fn spawn(
        session: &Arc<Session>,
        request: String,
        name: &'static str,
    ) -> Result<Self> {
        let mut child = Arc::clone(session)
            .arc_raw_command(request)
            .stdin(Stdio::piped())
            .stdout(Stdio::piped())
            .stderr(Stdio::piped())
            .spawn()
            .await?;

        let stdout = child.stdout().take().context("missing stdout")?;
        let stderr = child.stderr().take().context("missing stderr")?;

        Ok(Self {
            child: Some(child),
            stdout: BufReader::new(stdout),
            stderr: tokio::spawn(drain(stderr)),
            name,
        })
    }

    pub(crate) fn input(&mut self) -> Result<&mut Option<ChildStdin>> {
        Ok(self.child.as_mut().context("process exited")?.stdin())
    }

    pub(crate) async fn ready(&mut self) -> Result<()> {
        match self.next_event().await? {
            Some(Event::Ready) => Ok(()),
            Some(Event::Finished(_)) => anyhow::bail!("{} finished before ready", self.name),
            Some(Event::Failed(error)) => anyhow::bail!("{}: {error}", self.name),
            None => anyhow::bail!("{} exited before ready", self.name),
        }
    }

    pub(crate) async fn finish(&mut self) -> Result<WorkerReport> {
        let mut report = None;

        while let Some(event) = self.next_event().await? {
            match event {
                Event::Ready => anyhow::bail!("{}: unexpected ready", self.name),
                Event::Failed(error) => anyhow::bail!("{}: {error}", self.name),
                Event::Finished(value) => {
                    ensure!(report.is_none(), "{} sent multiple reports", self.name);
                    report = Some(value);
                }
            }
        }

        report.with_context(|| format!("{} exited without a report", self.name))
    }

    pub(crate) async fn next_event(&mut self) -> Result<Option<Event>> {
        let event = read_event(&mut self.stdout)
            .await
            .with_context(|| self.name)?;

        if event.is_none() {
            let child = self.child.take().context("process already exited")?;
            let status = child.wait().await;
            let bytes = (&mut self.stderr).await??;
            let stderr = String::from_utf8_lossy(&bytes);
            let status = status.with_context(|| format!("{}: {stderr}", self.name))?;

            ensure!(
                status.success(),
                "{}: {status}, stderr: {stderr}",
                self.name
            );
        }

        Ok(event)
    }

    pub(crate) async fn command(&mut self, command: Command) -> Result<()> {
        let mut line = serde_json::to_vec(&command)?;
        line.push(b'\n');
        let stdin = self.input()?.as_mut().context("missing stdin")?;

        stdin
            .write_all(&line)
            .await
            .with_context(|| format!("failed to send {command:?} to {}", self.name))
    }

    pub(crate) async fn abort(mut self, directory: &str) {
        let Some(mut child) = self.child.take() else {
            return;
        };
        child.stdin().take();
        let session = child.session();
        let mut wait = std::pin::pin!(child.wait());

        if timeout(Duration::from_millis(200), &mut wait).await.is_ok() {
            return;
        }

        // The mux protocol cannot send signals. Only target the executable in this
        // connection's private deployment, never other runs of the same benchmark.
        let kill = format!(
            r#"for p in /proc/[0-9]*; do
            if [ "$p/exe" -ef ./{directory}/{} ]; then kill -KILL "${{p##*/}}"; fi
        done"#,
            self.name
        );

        let stop = async {
            let _ = session.raw_command(kill).status().await;
            let _ = wait.await;
        };

        let _ = timeout(Duration::from_secs(3), stop).await;
    }
}

async fn read_event(reader: &mut (impl AsyncBufRead + Unpin)) -> Result<Option<Event>> {
    let mut line = Vec::new();

    let count = reader
        .take(EVENT_LIMIT + 1)
        .read_until(b'\n', &mut line)
        .await?;

    if count == 0 {
        return Ok(None);
    }

    ensure!(count as u64 <= EVENT_LIMIT, "worker event exceeds 16 MiB");
    ensure!(line.ends_with(b"\n"), "unterminated worker event");

    Ok(Some(
        serde_json::from_slice(&line).context("invalid worker event")?,
    ))
}

async fn drain(mut stderr: impl AsyncRead + Unpin) -> Result<Vec<u8>> {
    let mut bytes = Vec::new();

    (&mut stderr)
        .take(STDERR_LIMIT as u64)
        .read_to_end(&mut bytes)
        .await?;

    tokio::io::copy(&mut stderr, &mut tokio::io::sink()).await?;
    Ok(bytes)
}

////////////////////////////////////////////////////////////////////////////////

#[cfg(test)]
mod tests {
    use std::assert_matches;

    use anyhow::Result;
    use arctic_rt_bench_support::runtimes::tokio;
    use common::proto::{Event, WorkerReport};
    use serde_json::json;
    use tokio::io::BufReader;

    use super::{STDERR_LIMIT, drain, read_event};

    #[tokio::test]
    async fn split_and_coalesced_events() -> Result<()> {
        let data = b"\"ready\"\n\"ready\"\n{\"finished\":{\"bytes\":42}}\n";
        let mut reader = BufReader::with_capacity(4, data.as_slice());
        assert_matches!(read_event(&mut reader).await?, Some(Event::Ready));
        assert_matches!(read_event(&mut reader).await?, Some(Event::Ready));
        let event = read_event(&mut reader).await?;
        assert_matches!(event, Some(Event::Finished(WorkerReport(value))) if value == json!({"bytes": 42}));
        assert_matches!(read_event(&mut reader).await?, None);
        Ok(())
    }

    #[tokio::test]
    async fn rejects_malformed_and_truncated_events() {
        let mut malformed = b"invalid\n\"ready\"\n".as_slice();
        let mut truncated = b"\"ready\"".as_slice();
        assert!(read_event(&mut malformed).await.is_err());
        assert!(read_event(&mut truncated).await.is_err());
    }

    #[tokio::test]
    async fn stderr_is_bounded_and_drained() -> Result<()> {
        let bytes = vec![0; STDERR_LIMIT * 2];
        let mut input = bytes.as_slice();
        assert_eq!(drain(&mut input).await?.len(), STDERR_LIMIT);
        assert!(input.is_empty());
        Ok(())
    }
}
