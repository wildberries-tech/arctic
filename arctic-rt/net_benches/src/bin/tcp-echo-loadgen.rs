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

fn wait_for_start(ready: mpsc::Sender<mpsc::Sender<()>>) -> Result<()> {
    let (start, signal) = mpsc::channel();
    ready.send(start)?;
    drop(ready);
    signal.recv()?;
    Ok(())
}

fn mark_chunk(data: &mut [u8], seq: u32) {
    let bytes = seq.to_le_bytes();
    let len = bytes.len().min(data.len());
    data[..len].copy_from_slice(&bytes[..len]);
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

    let proxy_stream = load.traffic.filter(|t| t.profile.is_streaming());
    let (ready, waiting) = mpsc::channel();
    let mut total = Duration::ZERO;
    let mut max = Duration::ZERO;

    let elapsed = thread::scope(|scope| -> Result<Duration> {
        let mut workers = Vec::with_capacity(load.connections);

        for (id, mut stream) in streams.into_iter().enumerate() {
            if load.streaming_echo {
                let mut writer = stream.try_clone()?;
                let ready = ready.clone();

                let sender = Builder::new().spawn_scoped(scope, move || -> Result<_> {
                    let mut chunk = vec![id as u8; load.payload_bytes];
                    wait_for_start(ready)?;

                    for seq in 0..load.requests_per_connection {
                        mark_chunk(&mut chunk, seq);
                        writer.write_all(&chunk)?;
                    }

                    writer.shutdown(Shutdown::Write)?;
                    Ok((Duration::ZERO, Duration::ZERO, Instant::now()))
                })?;

                workers.push(sender);
            }

            let ready = ready.clone();

            let worker = Builder::new().spawn_scoped(scope, move || -> Result<_> {
                let size = if proxy_stream.is_some() {
                    0
                } else {
                    load.payload_bytes
                };

                let mut request = vec![id as u8; size];
                let mut reply = vec![0; size];
                let mut total = Duration::ZERO;
                let mut max = Duration::ZERO;
                wait_for_start(ready)?;

                if load.streaming_echo {
                    for seq in 0..load.requests_per_connection {
                        mark_chunk(&mut request, seq);
                        stream.read_exact(&mut reply)?;
                        ensure!(
                            reply == request,
                            "bad stream on connection {id}, chunk {seq}"
                        );
                    }

                    ensure!(stream.read(&mut [0])? == 0, "trailing stream data");
                    return Ok((total, max, Instant::now()));
                }

                if let Some(traffic) = proxy_stream {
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

    if load.streaming_echo || proxy_stream.is_some() {
        let bytes = count * load.payload_bytes as u64;
        let has_upload = proxy_stream.is_none_or(|t| t.has_upload());
        let has_download = proxy_stream.is_none_or(|t| t.has_download());
        let uploaded = if has_upload { bytes } else { 0 };
        let downloaded = if has_download { bytes } else { 0 };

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

////////////////////////////////////////////////////////////////////////////////

#[cfg(test)]
mod tests {
    use std::io::{Read, Write};
    use std::net::TcpListener;
    use std::thread;

    use anyhow::{Result, anyhow};
    use net_benches::EchoLoad;
    use net_benches::traffic::configure;

    use super::run;

    #[test]
    fn sends_all_chunks_before_waiting_for_echo() -> Result<()> {
        let listener = TcpListener::bind("127.0.0.1:0")?;

        let load = EchoLoad {
            address: listener.local_addr()?,
            connections: 1,
            requests_per_connection: 16,
            payload_bytes: 4096,
            streaming_echo: true,
            traffic: None,
        };

        // A request/response client would deadlock because the peer waits for FIN.
        let peer = thread::spawn(move || -> Result<()> {
            let (mut stream, _) = listener.accept()?;
            configure(&stream)?;
            let mut data = Vec::new();
            stream.read_to_end(&mut data)?;
            stream.write_all(&data)?;
            Ok(())
        });

        let metrics = run(load)?;
        peer.join().map_err(|_| anyhow!("peer panicked"))??;
        assert_eq!(metrics["uploaded_bytes"], 65536);
        assert_eq!(metrics["downloaded_bytes"], 65536);
        Ok(())
    }
}
