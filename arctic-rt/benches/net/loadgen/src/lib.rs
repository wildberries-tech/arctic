mod gate;
pub mod tcp;
pub mod udp;

use std::io::{self, Write};

use anyhow::Result;
use common::probe::{self, Request};
use common::proto::{Event, WorkerReport};
use serde::de::DeserializeOwned;
use serde_json::Value;
use tokio::runtime::Handle;

use common::{TIMEOUT, timed};

fn report(mut metrics: Value) -> WorkerReport {
    metrics["loadgen_threads"] = Handle::current().metrics().num_workers().into();
    WorkerReport(metrics)
}

fn emit(event: Event) -> Result<()> {
    let mut output = io::stdout().lock();
    serde_json::to_writer(&mut output, &event)?;
    writeln!(output)?;
    Ok(output.flush()?)
}

pub async fn run<T: DeserializeOwned>(
    execute: impl AsyncFnOnce(T) -> Result<WorkerReport>,
) -> Result<()> {
    let result = match Request::read() {
        Ok(Request::Run(load)) => execute(load).await,
        Ok(Request::Probe(params)) => probe::collect(params),
        Err(error) => Err(error),
    };

    match result {
        Ok(report) => emit(Event::Finished(report)),
        Err(error) => {
            emit(Event::Failed(format!("{error:#}")))?;
            Err(error)
        }
    }
}
