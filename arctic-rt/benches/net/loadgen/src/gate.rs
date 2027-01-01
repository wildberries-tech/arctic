use std::sync::Arc;
use std::time::Instant;

use anyhow::{Context, Result, bail, ensure};
use tokio::sync::{Semaphore, watch};
use tokio::task::JoinSet;

#[derive(Debug)]
pub(crate) struct Gate {
    ready: Arc<Semaphore>,
    start: watch::Sender<Instant>,
}

#[derive(Debug)]
pub(crate) struct Participant {
    ready: Arc<Semaphore>,
    start: watch::Receiver<Instant>,
}

impl Participant {
    pub(crate) async fn wait(mut self) -> Result<Instant> {
        self.ready.add_permits(1);
        self.start.changed().await?;
        Ok(*self.start.borrow())
    }
}

impl Gate {
    pub(crate) fn new() -> Self {
        Self {
            ready: Arc::new(Semaphore::new(0)),
            start: watch::channel(Instant::now()).0,
        }
    }

    pub(crate) fn participant(&self) -> Participant {
        Participant {
            ready: Arc::clone(&self.ready),
            start: self.start.subscribe(),
        }
    }

    pub(crate) async fn start<T: 'static>(self, tasks: &mut JoinSet<Result<T>>) -> Result<Instant> {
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
        self.start.send(start)?;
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
