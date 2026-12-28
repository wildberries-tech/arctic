use std::io::{Read, Write};
use std::net::{Shutdown, TcpStream};
use std::sync::mpsc;
use std::thread::{self, Builder};
use std::time::{Duration, Instant};

use anyhow::{Context, Result, anyhow, ensure};
use net_benches::ChurnLoad;
use net_benches::traffic::{TIMEOUT, configure, run_loadgen, wait_for_start};
use serde_json::{Value, json};

#[derive(Debug, Default)]
struct Timings {
    connect: Duration,
    cycle: Duration,
    longest: Duration,
}

fn main() -> Result<()> {
    run_loadgen(run)
}

fn cycle(load: ChurnLoad, request: &[u8], reply: &mut [u8]) -> Result<Duration> {
    let before = Instant::now();
    let mut stream = TcpStream::connect_timeout(&load.address, TIMEOUT)?;
    let connect = before.elapsed();
    configure(&stream)?;

    if !request.is_empty() {
        stream.write_all(request)?;
        stream.read_exact(reply)?;
        ensure!(reply == request, "invalid echo");
    }

    // Wait for the peer's FIN so even an empty cycle exercises accept and close.
    stream.shutdown(Shutdown::Write)?;
    ensure!(stream.read(&mut [0])? == 0, "unexpected trailing data");
    Ok(connect)
}

fn run(load: ChurnLoad) -> Result<Value> {
    ensure!(
        load.connections > 0 && load.cycles_per_client > 0,
        "empty churn workload"
    );

    let (ready, waiting) = mpsc::channel();
    let mut total = Timings::default();

    let elapsed = thread::scope(|scope| -> Result<Duration> {
        let mut workers = Vec::with_capacity(load.connections);

        for id in 0..load.connections {
            let ready = ready.clone();

            let worker = Builder::new().spawn_scoped(scope, move || -> Result<_> {
                let mut request = vec![id as u8; load.payload_bytes];
                let mut reply = vec![0; load.payload_bytes];
                let mut timings = Timings::default();
                wait_for_start(ready)?;

                for seq in 0..load.cycles_per_client {
                    if let Some(first) = request.first_mut() {
                        *first = seq as u8;
                    }

                    let before = Instant::now();

                    let connect = cycle(load, &request, &mut reply)
                        .with_context(|| format!("client {id}, cycle {seq}"))?;

                    let duration = before.elapsed();
                    timings.connect += connect;
                    timings.cycle += duration;
                    timings.longest = timings.longest.max(duration);
                }

                Ok((timings, Instant::now()))
            })?;

            workers.push(worker);
        }

        drop(ready);
        let starts: Vec<_> = waiting.into_iter().collect();
        let before = Instant::now();

        for start in starts {
            start.send(())?;
        }

        let mut end = before;

        for worker in workers {
            let result = worker
                .join()
                .map_err(|_| anyhow!("churn client panicked"))?;
            let (timings, finished) = result?;
            total.connect += timings.connect;
            total.cycle += timings.cycle;
            total.longest = total.longest.max(timings.longest);
            end = end.max(finished);
        }

        Ok(end - before)
    })?;

    let count = load.connections as u64 * u64::from(load.cycles_per_client);
    let seconds = elapsed.as_secs_f64();

    Ok(json!({
        "completed_connections": count,
        "elapsed_s": seconds,
        "connections_per_s": count as f64 / seconds,
        "mean_connect_us": total.connect.as_secs_f64() * 1e6 / count as f64,
        "mean_cycle_us": total.cycle.as_secs_f64() * 1e6 / count as f64,
        "max_cycle_us": total.longest.as_secs_f64() * 1e6,
    }))
}
