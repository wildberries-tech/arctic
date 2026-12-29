use std::io::{Read, Write};
use std::net::{Shutdown, TcpStream};
use std::sync::mpsc;
use std::thread::{self, Builder};
use std::time::{Duration, Instant};

use anyhow::{Result, anyhow, ensure};
use net_benches::traffic::{
    TCP_WARMUP, TCP_WARMUP_END, TIMEOUT, configure, run_loadgen, wait_for_start,
};
use net_benches::{EchoLoad, sockets};
use serde_json::{Value, json};

fn main() -> Result<()> {
    run_loadgen(run)
}

fn mark_chunk(data: &mut [u8], seq: u32) {
    let bytes = seq.to_le_bytes();
    let len = bytes.len().min(data.len());
    data[..len].copy_from_slice(&bytes[..len]);
}

const MAX_RTT_SAMPLES: usize = 256 * 1024 * 1024 / size_of::<Duration>();

fn rtt_buffer(connections: usize, requests: usize) -> Result<Vec<Duration>> {
    let count = connections
        .checked_mul(requests)
        .ok_or_else(|| anyhow!("RTT sample count overflow"))?;

    ensure!(count > 0, "no requests to measure");
    ensure!(
        count <= MAX_RTT_SAMPLES,
        "{count} RTT samples exceed the limit of {MAX_RTT_SAMPLES} (256 MiB)"
    );

    let mut samples = Vec::new();
    samples.try_reserve_exact(count)?;
    samples.resize(count, Duration::ZERO);
    Ok(samples)
}

fn rtt_percentiles_us(samples: &mut [Duration]) -> Result<[f64; 4]> {
    ensure!(!samples.is_empty(), "no RTT samples");
    samples.sort_unstable();

    // Compute one-based nearest ranks in u64 to avoid overflow on 32-bit targets.
    let percentiles = [500, 950, 990, 999].map(|permille: u64| {
        let rank = (samples.len() as u64 * permille).div_ceil(1000);
        samples[rank as usize - 1].as_secs_f64() * 1e6
    });

    Ok(percentiles)
}

fn warmup(
    load: &EchoLoad,
    mut stream: &TcpStream,
    request: &mut [u8],
    reply: &mut [u8],
) -> Result<u64> {
    if let Some(traffic) = load.traffic {
        return traffic.warmup_client(stream);
    }

    let duration = Duration::from_millis(load.warmup_ms);
    let start = Instant::now();
    let mut blocks = 0;
    request.fill(TCP_WARMUP);

    loop {
        if !load.streaming_echo {
            stream.write_all(request)?;
        }

        stream.read_exact(reply)?;

        if load.streaming_echo && reply.first() == Some(&TCP_WARMUP_END) {
            ensure!(
                reply.iter().all(|&b| b == TCP_WARMUP_END),
                "invalid warmup marker"
            );
            break;
        }

        ensure!(reply == request, "invalid warmup echo");
        blocks += 1;

        if !load.streaming_echo && start.elapsed() >= duration {
            break;
        }
    }

    Ok(blocks)
}

fn run(load: EchoLoad) -> Result<Value> {
    ensure!(load.payload_bytes > 0, "empty payload");
    let proxy_stream = load.traffic.filter(|t| t.profile.is_streaming());
    let is_streaming = load.streaming_echo || proxy_stream.is_some();
    let requests = load.requests_per_connection as usize;

    let mut samples = if is_streaming {
        Vec::new()
    } else {
        rtt_buffer(load.connections, requests)?
    };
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

    let socket = streams
        .first()
        .map(|s| sockets::client(s, libc::IPPROTO_TCP));

    let load = &load;
    let mut warmup_blocks = 0u64;
    let mut total = Duration::ZERO;
    let mut max = Duration::ZERO;

    let elapsed = thread::scope(|scope| -> Result<Duration> {
        let (ready, waiting) = mpsc::channel();
        let (warm_ready, warm_waiting) = mpsc::channel();
        let mut workers = Vec::with_capacity(load.connections);
        let mut chunks = samples.chunks_mut(requests.max(1));

        for (id, mut stream) in streams.into_iter().enumerate() {
            if load.streaming_echo {
                let mut writer = stream.try_clone()?;
                let ready = ready.clone();
                let warm_ready = warm_ready.clone();

                let sender = Builder::new().spawn_scoped(scope, move || -> Result<_> {
                    let mut chunk = vec![id as u8; load.payload_bytes];

                    if load.warmup_ms > 0 {
                        wait_for_start(warm_ready)?;
                        chunk.fill(TCP_WARMUP);
                        let duration = Duration::from_millis(load.warmup_ms);
                        let start = Instant::now();

                        loop {
                            writer.write_all(&chunk)?;

                            if start.elapsed() >= duration {
                                break;
                            }
                        }

                        // Drain the entire stream before releasing the measurement barrier.
                        chunk.fill(TCP_WARMUP_END);
                        writer.write_all(&chunk)?;
                        chunk.fill(id as u8);
                    } else {
                        drop(warm_ready);
                    }

                    wait_for_start(ready)?;

                    for seq in 0..load.requests_per_connection {
                        mark_chunk(&mut chunk, seq);
                        writer.write_all(&chunk)?;
                    }

                    writer.shutdown(Shutdown::Write)?;
                    Ok((Duration::ZERO, Duration::ZERO, Instant::now(), 0))
                })?;

                workers.push(sender);
            }

            let ready = ready.clone();
            let warm_ready = warm_ready.clone();
            let rtts = chunks.next().unwrap_or_default();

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

                let blocks = if load.warmup_ms > 0 {
                    wait_for_start(warm_ready)?;
                    let blocks = warmup(load, &stream, &mut request, &mut reply)?;
                    request.fill(id as u8);
                    blocks
                } else {
                    drop(warm_ready);
                    0
                };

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
                    return Ok((total, max, Instant::now(), blocks));
                }

                if let Some(traffic) = proxy_stream {
                    traffic.client(&stream)?;
                    return Ok((total, max, Instant::now(), blocks));
                }

                for (seq, sample) in rtts.iter_mut().enumerate() {
                    request[0] = seq as u8;
                    let before = Instant::now();
                    stream.write_all(&request)?;
                    stream.read_exact(&mut reply)?;
                    let rtt = before.elapsed();

                    ensure!(
                        reply == request,
                        "bad echo on connection {id}, request {seq}"
                    );

                    *sample = rtt;
                    total += rtt;
                    max = max.max(rtt);
                }

                let finished = Instant::now();

                if load.traffic.is_some() {
                    stream.shutdown(Shutdown::Write)?;
                    ensure!(stream.read(&mut [0])? == 0, "trailing proxy data");
                }

                Ok((total, max, finished, blocks))
            })?;

            workers.push(worker);
        }

        drop(ready);
        drop(warm_ready);
        let warm_starts: Vec<_> = warm_waiting.into_iter().collect();

        for start in warm_starts {
            start.send(())?;
        }

        // If a thread fails to start, closing the channel unblocks the waiting threads.
        let starts: Vec<_> = waiting.into_iter().collect();
        ensure!(starts.len() == workers.len(), "TCP warmup failed");
        let before = Instant::now();

        for start in starts {
            start.send(())?;
        }

        let mut end = before;

        for worker in workers {
            let result = worker.join().map_err(|_| anyhow!("load thread panicked"))?;
            let (sum, peak, finished, blocks) = result?;
            warmup_blocks += blocks;
            total += sum;
            max = max.max(peak);
            end = end.max(finished);
        }

        Ok(end - before)
    })?;

    let count = load.connections as u64 * u64::from(load.requests_per_connection);
    let seconds = elapsed.as_secs_f64();

    if is_streaming {
        let bytes = count * load.payload_bytes as u64;
        let has_upload = proxy_stream.is_none_or(|t| t.has_upload());
        let has_download = proxy_stream.is_none_or(|t| t.has_download());
        let uploaded = if has_upload { bytes } else { 0 };
        let downloaded = if has_download { bytes } else { 0 };

        return Ok(json!({
            "elapsed_s": seconds,
            "socket": socket,
            "warmup_blocks": warmup_blocks,
            "uploaded_bytes": uploaded,
            "downloaded_bytes": downloaded,
            "upload_bytes_per_s": uploaded as f64 / seconds,
            "download_bytes_per_s": downloaded as f64 / seconds,
        }));
    }

    let [p50, p95, p99, p999] = rtt_percentiles_us(&mut samples)?;

    Ok(json!({
        "socket": socket,
        "warmup_blocks": warmup_blocks,
        "requests": count,
        "elapsed_s": seconds,
        "requests_per_s": count as f64 / seconds,
        "payload_bytes_per_s_each_way": count as f64 * load.payload_bytes as f64 / seconds,
        "mean_rtt_us": total.as_secs_f64() * 1e6 / count as f64,
        "p50_rtt_us": p50,
        "p95_rtt_us": p95,
        "p99_rtt_us": p99,
        "p999_rtt_us": p999,
        "max_rtt_us": max.as_secs_f64() * 1e6,
    }))
}

////////////////////////////////////////////////////////////////////////////////

#[cfg(test)]
mod tests {
    use std::io::{Read, Write};
    use std::net::TcpListener;
    use std::thread;
    use std::time::Duration;

    use anyhow::{Result, anyhow};
    use net_benches::EchoLoad;
    use net_benches::traffic::configure;

    use test_case::test_case;

    use super::{MAX_RTT_SAMPLES, rtt_buffer, rtt_percentiles_us, run};

    #[test]
    fn nearest_ranks_span_all_connections() -> Result<()> {
        let mut samples = rtt_buffer(2, 501)?;

        for (index, sample) in samples.iter_mut().rev().enumerate() {
            *sample = Duration::from_nanos((index as u64 + 1) * 1000 + 250);
        }

        let actual = rtt_percentiles_us(&mut samples)?;
        let expected = [501.25, 952.25, 992.25, 1001.25];

        for (value, target) in actual.into_iter().zip(expected) {
            assert!((value - target).abs() < 1e-9);
        }

        Ok(())
    }

    #[test_case(0, 1; "no connections")]
    #[test_case(1, 0; "no requests")]
    #[test_case(MAX_RTT_SAMPLES / 2 + 1, 2; "combined limit")]
    #[test_case(usize::MAX, 2; "count overflow")]
    fn rejects_invalid_sample_counts(connections: usize, requests: usize) {
        assert!(rtt_buffer(connections, requests).is_err());
    }

    const RTT_KEYS: [&str; 4] = ["p50_rtt_us", "p95_rtt_us", "p99_rtt_us", "p999_rtt_us"];

    #[test]
    fn single_echo_reports_max_at_every_percentile() -> Result<()> {
        let listener = TcpListener::bind("127.0.0.1:0")?;

        let load = EchoLoad {
            warmup_ms: 0,
            address: listener.local_addr()?,
            connections: 1,
            requests_per_connection: 1,
            payload_bytes: 1,
            streaming_echo: false,
            traffic: None,
        };

        let peer = thread::spawn(move || -> Result<()> {
            let (mut stream, _) = listener.accept()?;
            configure(&stream)?;
            let mut data = [0];
            stream.read_exact(&mut data)?;
            stream.write_all(&data)?;
            Ok(())
        });

        let metrics = run(load)?;
        peer.join().map_err(|_| anyhow!("peer panicked"))??;

        for key in RTT_KEYS {
            assert_eq!(metrics[key], metrics["max_rtt_us"]);
        }

        Ok(())
    }

    #[test]
    fn sends_all_chunks_before_waiting_for_echo() -> Result<()> {
        let listener = TcpListener::bind("127.0.0.1:0")?;

        let load = EchoLoad {
            warmup_ms: 0,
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

        for key in RTT_KEYS {
            assert!(metrics.get(key).is_none());
        }
        Ok(())
    }
}
