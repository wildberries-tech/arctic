use std::io::{self, Read, Write};
use std::net::SocketAddr;
use std::process;
use std::sync::Arc;
use std::thread;
use std::time::Instant;

use anyhow::{Context, Result, bail, ensure};
use serde::Deserialize;
use serde::de::DeserializeOwned;
use serde_json::Value;
use tokio::net::TcpStream;
use tokio::runtime::{Builder, Runtime};
use tokio::sync::{Semaphore, watch};
use tokio::task::JoinSet;
use tokio::time::timeout;

use crate::traffic::TIMEOUT;
use crate::{DEFAULT_LOADGEN_THREADS, parameters, validate_worker_threads};

#[derive(Debug, Deserialize)]
struct Parameters<T> {
    loadgen_threads: Option<usize>,
    #[serde(flatten)]
    load: T,
}

pub fn runtime<T: DeserializeOwned>() -> Result<(Runtime, T)> {
    let Parameters {
        loadgen_threads,
        load,
    } = parameters()?;

    let threads = loadgen_threads.unwrap_or(DEFAULT_LOADGEN_THREADS);
    let runtime = worker_runtime(threads, "measurement.loadgen_threads")?;
    Ok((runtime, load))
}

pub fn worker_runtime(threads: usize, setting: &str) -> Result<Runtime> {
    validate_worker_threads(threads, setting)?;

    Ok(Builder::new_multi_thread()
        .worker_threads(threads)
        .enable_io()
        .enable_time()
        .build()?)
}

pub fn run_controlled<T: DeserializeOwned>(
    run: impl AsyncFnOnce(T) -> Result<Value>,
) -> Result<()> {
    let (runtime, load) = runtime()?;
    let mut report = runtime.block_on(run(load))?;
    report["loadgen_threads"] = runtime.metrics().num_workers().into();
    writeln!(io::stdout(), "{report}")?;
    Ok(())
}

pub fn run_loadgen<T: DeserializeOwned>(run: impl AsyncFnOnce(T) -> Result<Value>) -> Result<()> {
    // A blocking stdin read must not hold a Tokio worker or prevent runtime shutdown.
    thread::Builder::new().spawn(|| {
        let _ = io::stdin().read(&mut [0]);
        process::exit(1);
    })?;

    run_controlled(run)
}

pub async fn timed<T>(operation: impl Future<Output = io::Result<T>>) -> Result<T> {
    Ok(timeout(TIMEOUT, operation)
        .await
        .context("Tokio I/O timed out")??)
}

pub async fn connect(address: SocketAddr) -> Result<TcpStream> {
    let stream = timed(TcpStream::connect(address)).await?;
    stream.set_nodelay(true)?;
    Ok(stream)
}

#[derive(Debug)]
pub struct Gate {
    ready: Arc<Semaphore>,
    start: watch::Sender<()>,
}

#[derive(Debug)]
pub struct Participant {
    ready: Arc<Semaphore>,
    start: watch::Receiver<()>,
}

impl Participant {
    pub async fn wait(mut self) -> Result<()> {
        self.ready.add_permits(1);
        self.start.changed().await?;
        Ok(())
    }
}

impl Default for Gate {
    fn default() -> Self {
        Self::new()
    }
}

impl Gate {
    pub fn new() -> Self {
        Self {
            ready: Arc::new(Semaphore::new(0)),
            start: watch::channel(()).0,
        }
    }

    pub fn participant(&self) -> Participant {
        Participant {
            ready: Arc::clone(&self.ready),
            start: self.start.subscribe(),
        }
    }

    pub async fn start<T: 'static>(self, tasks: &mut JoinSet<Result<T>>) -> Result<Instant> {
        ensure!(!tasks.is_empty(), "no loadgen tasks");
        let count = u32::try_from(tasks.len())?;

        // A failed warm-up must release the other clients instead of stranding a barrier.
        tokio::select! {
            permits = self.ready.acquire_many(count) => permits?.forget(),
            result = tasks.join_next() => {
                let task = result.context("missing loadgen task")?;
                task??;
                bail!("loadgen task finished before start");
            }
        }

        let start = Instant::now();
        self.start.send(())?;
        Ok(start)
    }
}

////////////////////////////////////////////////////////////////////////////////

#[cfg(test)]
mod tests {
    use std::time::Duration;

    use anyhow::{Result, bail};
    use tokio::task::JoinSet;
    use tokio::time::timeout;

    use super::Gate;

    #[tokio::test]
    async fn failure_before_start_is_not_a_deadlock() -> Result<()> {
        let gate = Gate::new();
        let mut tasks = JoinSet::new();
        tasks.spawn(gate.participant().wait());
        tasks.spawn(async { bail!("warmup failed") });
        let result = timeout(Duration::from_secs(1), gate.start(&mut tasks)).await?;
        let error = result.expect_err("early failure");
        assert_eq!(error.to_string(), "warmup failed");
        Ok(())
    }
}
