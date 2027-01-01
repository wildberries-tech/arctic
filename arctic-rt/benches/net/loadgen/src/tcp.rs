mod churn;
mod echo;
mod idle;
mod proxy;
mod send;

use std::net::SocketAddr;

use anyhow::Result;
use common::proto::{ChurnLoad, EchoLoad, IdleLoad, SendLoad, WorkerReport};
use tokio::net::TcpStream;

use crate::timed;

async fn connect(address: SocketAddr) -> Result<TcpStream> {
    let stream = timed(TcpStream::connect(address)).await?;
    stream.set_nodelay(true)?;
    Ok(stream)
}

pub async fn churn(load: ChurnLoad) -> Result<WorkerReport> {
    churn::run(load).await
}

pub async fn echo(load: EchoLoad) -> Result<WorkerReport> {
    echo::run(load).await
}

/// After `Event::Ready`, send `Command::Wake` to wake the idle connections.
pub async fn idle(load: IdleLoad) -> Result<WorkerReport> {
    idle::run(load).await
}

pub async fn send(load: SendLoad) -> Result<WorkerReport> {
    send::run(load).await
}

#[cfg(test)]
fn configure(stream: &std::net::TcpStream) -> Result<()> {
    stream.set_nodelay(true)?;
    stream.set_read_timeout(Some(crate::TIMEOUT))?;
    stream.set_write_timeout(Some(crate::TIMEOUT))?;
    Ok(())
}
