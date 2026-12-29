use std::io::{self, Read, Write};
use std::net::TcpStream;
use std::thread;
use std::time::{Duration, Instant};

use anyhow::{Context, Result, ensure};
use net_benches::traffic::{TIMEOUT, configure};
use net_benches::{IdleLoad, parameters, sockets};
use serde_json::json;

fn probe(stream: &mut TcpStream, tag: u64) -> Result<Duration> {
    let request = tag.to_be_bytes();
    let mut reply = [0; 8];
    let start = Instant::now();
    stream.write_all(&request)?;
    stream.read_exact(&mut reply)?;
    let rtt = start.elapsed();
    ensure!(reply == request, "invalid probe reply");
    Ok(rtt)
}

fn main() -> Result<()> {
    let load: IdleLoad = parameters()?;
    ensure!(load.connections > 0, "empty idle workload");
    let mut sockets = Vec::with_capacity(load.connections);
    let mut latencies = Vec::with_capacity(load.connections);

    // An echo proves that accept and the first read have completed on every socket.
    for id in 0..load.connections {
        let mut stream = TcpStream::connect_timeout(&load.address, TIMEOUT)
            .with_context(|| format!("opening idle connection {id}"))?;

        configure(&stream)?;
        probe(&mut stream, id as u64).with_context(|| format!("warming up connection {id}"))?;
        sockets.push(stream);
    }

    let socket = sockets::client(
        sockets.first().context("missing idle socket")?,
        libc::IPPROTO_TCP,
    );

    if load.warmup_ms > 0 {
        thread::sleep(Duration::from_millis(load.warmup_ms));
    }

    writeln!(io::stdout(), "READY")?;
    io::stdout().flush()?;
    let mut command = [0];
    io::stdin().read_exact(&mut command)?;
    ensure!(command == *b"W", "expected wake command");

    let mut total = Duration::ZERO;

    for (id, stream) in sockets.iter_mut().enumerate() {
        let rtt = probe(stream, !(id as u64)).with_context(|| format!("waking connection {id}"))?;

        total += rtt;
        latencies.push(rtt);
    }

    latencies.sort_unstable();
    let rank = (latencies.len() * 99).div_ceil(100);
    let p99 = latencies.get(rank - 1).context("missing wake latency")?;

    let report = json!({
        "socket": socket,
        "verified_connections": latencies.len(),
        "mean_wake_us": total.as_secs_f64() * 1e6 / latencies.len() as f64,
        "p99_wake_us": p99.as_secs_f64() * 1e6,
    });

    writeln!(io::stdout(), "{report}")?;
    Ok(())
}
