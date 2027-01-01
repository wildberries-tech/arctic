use anyhow::Result;
use common::probe::{self, Request};
use common::proto::{Event, WorkerReport};
use upstream::{emit, tcp};

async fn run() -> Result<WorkerReport> {
    match Request::read()? {
        Request::Run(params) => tcp::run(params).await,
        Request::Probe(params) => probe::collect(params),
    }
}

#[tokio::main]
async fn main() -> Result<()> {
    match run().await {
        Ok(report) => emit(Event::Finished(report)),
        Err(error) => {
            emit(Event::Failed(format!("{error:#}")))?;
            Err(error)
        }
    }
}
