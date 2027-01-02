use std::time::{Duration, Instant};

use anyhow::{Context, Result, ensure};
use common::proto::{Command, Event, IdleLoad, WorkerReport};
use common::sockets;
use common::tcp::validate_connections;
use serde_json::json;
use tokio::io::{AsyncReadExt, AsyncWriteExt};
use tokio::net::TcpStream;
use tokio::time::sleep;

use crate::{emit, report, timed};

use super::connect;

async fn probe(stream: &mut TcpStream, tag: u64) -> Result<Duration> {
    let request = tag.to_be_bytes();
    let mut reply = [0; 8];
    let start = Instant::now();
    timed(stream.write_all(&request)).await?;
    timed(stream.read_exact(&mut reply)).await?;
    let rtt = start.elapsed();
    ensure!(reply == request, "invalid probe reply");
    Ok(rtt)
}

pub(super) async fn run(load: IdleLoad) -> Result<WorkerReport> {
    validate_connections(load.connections)?;

    let mut sockets = Vec::with_capacity(load.connections);
    let mut latencies = Vec::with_capacity(load.connections);

    // An echo proves that accept and the first read have completed on every socket.
    for id in 0..load.connections {
        let mut stream = connect(load.address)
            .await
            .with_context(|| format!("opening idle connection {id}"))?;

        probe(&mut stream, id as u64)
            .await
            .with_context(|| format!("warming up connection {id}"))?;

        sockets.push(stream);
    }

    let socket = sockets::sample(sockets.first().context("missing idle socket")?);

    if load.warmup_ms > 0 {
        sleep(Duration::from_millis(load.warmup_ms)).await;
    }

    emit(Event::Ready)?;
    common::wait_for(Command::Wake).await?;

    let mut total = Duration::ZERO;

    for (id, stream) in sockets.iter_mut().enumerate() {
        let rtt = probe(stream, !(id as u64))
            .await
            .with_context(|| format!("waking connection {id}"))?;

        total += rtt;
        latencies.push(rtt);
    }

    latencies.sort_unstable();
    let rank = (latencies.len() * 99).div_ceil(100);
    let p99 = latencies.get(rank - 1).context("missing wake latency")?;

    Ok(report(json!({
        "socket": socket,
        "verified_connections": latencies.len(),
        "mean_wake_us": total.as_secs_f64() * 1e6 / latencies.len() as f64,
        "p99_wake_us": p99.as_secs_f64() * 1e6,
    })))
}
