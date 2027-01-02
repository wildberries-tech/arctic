mod echo;
mod flow;

use anyhow::Result;
use common::proto::{UdpFlow, UdpLoad, WorkerReport};
use common::udp::client_address;

pub async fn echo(load: UdpLoad) -> Result<WorkerReport> {
    echo::run(load).await
}

/// A receiver emits `Event::Ready` and reports its counters on `Command::Stop`.
pub async fn flow(load: UdpFlow) -> Result<WorkerReport> {
    flow::run(load).await
}
