use std::io::{self, Read, Write};
use std::net::{Shutdown, TcpStream};
use std::process;
use std::sync::mpsc;
use std::thread::{self, Builder};
use std::time::{Duration, Instant};

use anyhow::{Result, anyhow, ensure};
use net_benches::traffic::{TIMEOUT, configure};
use net_benches::{EchoLoad, parameters};
use serde_json::{Value, json};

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
        configure(&stream)?;
        streams.push(stream);
    }

    // Exclude the proxy's outgoing connection setup from every timed profile.
    if load.traffic.is_some() {
        for stream in &mut streams {
            let mut ready = [0];
            stream.read_exact(&mut ready)?;
            ensure!(ready == *b"R", "invalid upstream handshake");
        }
    }

    let streaming = load.traffic.filter(|t| t.profile.is_streaming());
    let (ready, waiting) = mpsc::channel();
    let mut total = Duration::ZERO;
    let mut max = Duration::ZERO;

    let elapsed = thread::scope(|scope| -> Result<Duration> {
        let mut workers = Vec::with_capacity(load.connections);

        for (id, mut stream) in streams.into_iter().enumerate() {
            let ready = ready.clone();

            let worker = Builder::new().spawn_scoped(scope, move || -> Result<_> {
                let size = if streaming.is_some() {
                    0
                } else {
                    load.payload_bytes
                };

                let mut request = vec![id as u8; size];
                let mut reply = vec![0; size];
                let mut total = Duration::ZERO;
                let mut max = Duration::ZERO;
                let (start, signal) = mpsc::channel();
                ready.send(start)?;
                drop(ready);
                signal.recv()?;

                if let Some(traffic) = streaming {
                    traffic.client(&stream)?;
                    return Ok((total, max, Instant::now()));
                }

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

                let finished = Instant::now();

                if load.traffic.is_some() {
                    stream.shutdown(Shutdown::Write)?;
                    ensure!(stream.read(&mut [0])? == 0, "trailing proxy data");
                }

                Ok((total, max, finished))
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

    if let Some(traffic) = streaming {
        let bytes = count * load.payload_bytes as u64;
        let uploaded = if traffic.has_upload() { bytes } else { 0 };
        let downloaded = if traffic.has_download() { bytes } else { 0 };

        return Ok(json!({
            "elapsed_s": seconds,
            "uploaded_bytes": uploaded,
            "downloaded_bytes": downloaded,
            "upload_bytes_per_s": uploaded as f64 / seconds,
            "download_bytes_per_s": downloaded as f64 / seconds,
        }));
    }

    Ok(json!({
        "requests": count,
        "elapsed_s": seconds,
        "requests_per_s": count as f64 / seconds,
        "payload_bytes_per_s_each_way": count as f64 * load.payload_bytes as f64 / seconds,
        "mean_rtt_us": total.as_secs_f64() * 1e6 / count as f64,
        "max_rtt_us": max.as_secs_f64() * 1e6,
    }))
}
