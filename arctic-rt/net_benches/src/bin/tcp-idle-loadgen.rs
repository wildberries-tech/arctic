use std::io::{self, Read, Write};
use std::time::{Duration, Instant};

use anyhow::{Context, Result, ensure};
use net_benches::loadgen::{connect, run_controlled, timed};
use net_benches::{IdleLoad, sockets};
use serde_json::{Value, json};
use tokio::io::{AsyncReadExt, AsyncWriteExt};
use tokio::net::TcpStream;
use tokio::time::sleep;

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

fn main() -> Result<()> {
    run_controlled(run)
}

async fn run(load: IdleLoad) -> Result<Value> {
    ensure!(load.connections > 0, "empty idle workload");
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

    let socket = sockets::client(
        sockets.first().context("missing idle socket")?,
        libc::IPPROTO_TCP,
    );

    if load.warmup_ms > 0 {
        sleep(Duration::from_millis(load.warmup_ms)).await;
    }

    // run_controlled drives this future on the control thread, not a Tokio worker.
    writeln!(io::stdout(), "READY")?;
    io::stdout().flush()?;
    let mut command = [0];
    io::stdin().read_exact(&mut command)?;
    ensure!(command == *b"W", "expected wake command");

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

    Ok(json!({
        "socket": socket,
        "verified_connections": latencies.len(),
        "mean_wake_us": total.as_secs_f64() * 1e6 / latencies.len() as f64,
        "p99_wake_us": p99.as_secs_f64() * 1e6,
    }))
}
