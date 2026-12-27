use std::io::{self, Read, Write};
use std::net::TcpStream;
use std::process;
use std::sync::mpsc;
use std::thread::{self, Builder};
use std::time::{Duration, Instant};

use anyhow::{Result, anyhow, ensure};
use net_benches::{EchoLoad, parameters};
use serde_json::{Value, json};

const TIMEOUT: Duration = Duration::from_secs(10);

fn main() -> Result<()> {
    // Stop generating traffic if the orchestrator disconnects.
    Builder::new().spawn(|| {
        let _ = io::stdin().read(&mut [0]);
        process::exit(1);
    })?;

    writeln!(io::stdout(), "{}", run(parameters()?)?)?;
    Ok(())
}

fn run(load: EchoLoad) -> Result<Value> {
    ensure!(load.payload_bytes > 0, "empty payload");
    let mut streams = Vec::with_capacity(load.connections);

    for _ in 0..load.connections {
        let stream = TcpStream::connect_timeout(&load.address, TIMEOUT)?;
        stream.set_nodelay(true)?;
        stream.set_read_timeout(Some(TIMEOUT))?;
        stream.set_write_timeout(Some(TIMEOUT))?;
        streams.push(stream);
    }

    let (ready, waiting) = mpsc::channel();
    let mut total = Duration::ZERO;
    let mut max = Duration::ZERO;

    let elapsed = thread::scope(|scope| -> Result<Duration> {
        let mut workers = Vec::with_capacity(load.connections);

        for (id, mut stream) in streams.into_iter().enumerate() {
            let ready = ready.clone();

            let worker = Builder::new().spawn_scoped(scope, move || -> Result<_> {
                let mut request = vec![id as u8; load.payload_bytes];
                let mut reply = vec![0; load.payload_bytes];
                let mut total = Duration::ZERO;
                let mut max = Duration::ZERO;
                let (start, signal) = mpsc::channel();
                ready.send(start)?;
                drop(ready);
                signal.recv()?;

                for seq in 0..load.requests_per_connection {
                    request[0] = seq as u8;
                    let before = Instant::now();
                    stream.write_all(&request)?;
                    stream.read_exact(&mut reply)?;
                    let rtt = before.elapsed();

                    ensure!(
                        reply == request,
                        "bad echo on connection {id}, request {seq}"
                    );

                    total += rtt;
                    max = max.max(rtt);
                }

                Ok((total, max, Instant::now()))
            })?;

            workers.push(worker);
        }

        drop(ready);

        // If a thread fails to start, closing the channel unblocks the waiting threads.
        let starts: Vec<_> = waiting.into_iter().collect();
        let before = Instant::now();

        for start in starts {
            start.send(())?;
        }

        let mut end = before;

        for worker in workers {
            let result = worker.join().map_err(|_| anyhow!("load thread panicked"))?;
            let (sum, peak, finished) = result?;
            total += sum;
            max = max.max(peak);
            end = end.max(finished);
        }

        Ok(end - before)
    })?;

    let count = load.connections as u64 * u64::from(load.requests_per_connection);
    let seconds = elapsed.as_secs_f64();

    Ok(json!({
        "requests": count,
        "elapsed_s": seconds,
        "requests_per_s": count as f64 / seconds,
        "payload_bytes_per_s_each_way": count as f64 * load.payload_bytes as f64 / seconds,
        "mean_rtt_us": total.as_secs_f64() * 1e6 / count as f64,
        "max_rtt_us": max.as_secs_f64() * 1e6,
    }))
}
