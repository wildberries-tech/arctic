use std::time::{Duration, Instant};

use anyhow::{Result, anyhow, ensure};
use net_benches::loadgen::{Gate, Participant, connect, run_loadgen, timed};
use net_benches::traffic::{TCP_WARMUP, TCP_WARMUP_END};
use net_benches::{EchoLoad, sockets};
use serde_json::{Value, json};
use tokio::io::{AsyncReadExt, AsyncWriteExt};
use tokio::net::TcpStream;
use tokio::task::JoinSet;

fn main() -> Result<()> {
    run_loadgen(run)
}

fn mark_chunk(data: &mut [u8], seq: u32) {
    let bytes = seq.to_le_bytes();
    let len = bytes.len().min(data.len());
    data[..len].copy_from_slice(&bytes[..len]);
}

// The budget covers both per-client samples and the combined percentile buffer.
const MAX_RTT_SAMPLES: usize = 256 * 1024 * 1024 / (2 * size_of::<u64>());

fn rtt_buffer(connections: usize, requests: usize) -> Result<Vec<u64>> {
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

    Ok(samples)
}

fn rtt_percentiles_us(samples: &mut [u64]) -> Result<[f64; 4]> {
    ensure!(!samples.is_empty(), "no RTT samples");
    samples.sort_unstable();

    // Compute one-based nearest ranks in u64 to avoid overflow on 32-bit targets.
    let percentiles = [500, 950, 990, 999].map(|permille: u64| {
        let rank = (samples.len() as u64 * permille).div_ceil(1000);
        samples[rank as usize - 1] as f64 / 1000.
    });

    Ok(percentiles)
}

#[derive(Debug)]
struct Sample {
    finished: Instant,
    blocks: u64,
    rtts: Vec<u64>,
}

async fn stream_blocks(
    stream: &mut TcpStream,
    chunk: &mut [u8],
    expected: &mut [u8],
    reply: &mut [u8],
    count: u32,
    warmup: Duration,
) -> Result<u64> {
    let (mut reader, mut writer) = stream.split();
    let is_warmup = !warmup.is_zero();

    let send = async {
        if is_warmup {
            chunk.fill(TCP_WARMUP);
            let start = Instant::now();

            loop {
                timed(writer.write_all(chunk)).await?;

                if start.elapsed() >= warmup {
                    break;
                }
            }

            chunk.fill(TCP_WARMUP_END);
            timed(writer.write_all(chunk)).await?;
        } else {
            for seq in 0..count {
                mark_chunk(chunk, seq);
                timed(writer.write_all(chunk)).await?;
            }

            timed(writer.shutdown()).await?;
        }

        Ok::<_, anyhow::Error>(())
    };

    let receive = async {
        if is_warmup {
            expected.fill(TCP_WARMUP);
            let mut blocks = 0;

            loop {
                timed(reader.read_exact(reply)).await?;

                if reply.first() == Some(&TCP_WARMUP_END) {
                    ensure!(
                        reply.iter().all(|&b| b == TCP_WARMUP_END),
                        "invalid warmup marker"
                    );
                    return Ok(blocks);
                }

                ensure!(reply == expected, "invalid warmup echo");
                blocks += 1;
            }
        }

        for seq in 0..count {
            mark_chunk(expected, seq);
            timed(reader.read_exact(reply)).await?;
            ensure!(reply == expected, "bad stream chunk {seq}");
        }

        ensure!(
            timed(reader.read(&mut [0])).await? == 0,
            "trailing stream data"
        );
        Ok(0)
    };

    let (_, blocks) = tokio::try_join!(send, receive)?;
    Ok(blocks)
}

async fn client(
    load: EchoLoad,
    id: usize,
    mut stream: TcpStream,
    mut rtts: Vec<u64>,
    warm: Option<Participant>,
    ready: Participant,
) -> Result<Sample> {
    let proxy_stream = load.traffic.filter(|t| t.profile.is_streaming());
    let size = if proxy_stream.is_some() {
        0
    } else {
        load.payload_bytes
    };
    let mut request = vec![id as u8; size];
    let mut reply = vec![0; size];
    let mut chunk = vec![id as u8; if load.streaming_echo { size } else { 0 }];
    let mut blocks = 0;

    if load.traffic.is_some() {
        let mut token = [0];
        timed(stream.read_exact(&mut token)).await?;
        ensure!(token == *b"R", "invalid upstream handshake");
    }

    if let Some(warm) = warm {
        warm.wait().await?;
        let duration = Duration::from_millis(load.warmup_ms);

        if let Some(traffic) = load.traffic {
            blocks = traffic.warmup_client(&mut stream).await?;
        } else if load.streaming_echo {
            blocks = stream_blocks(
                &mut stream,
                &mut chunk,
                &mut request,
                &mut reply,
                0,
                duration,
            )
            .await?;
            chunk.fill(id as u8);
        } else {
            request.fill(TCP_WARMUP);
            let start = Instant::now();

            loop {
                timed(stream.write_all(&request)).await?;
                timed(stream.read_exact(&mut reply)).await?;
                ensure!(reply == request, "invalid warmup echo");
                blocks += 1;

                if start.elapsed() >= duration {
                    break;
                }
            }
        }

        request.fill(id as u8);
    }

    ready.wait().await?;

    if load.streaming_echo {
        stream_blocks(
            &mut stream,
            &mut chunk,
            &mut request,
            &mut reply,
            load.requests_per_connection,
            Duration::ZERO,
        )
        .await?;
    } else if let Some(traffic) = proxy_stream {
        traffic.client(&mut stream).await?;
    } else {
        for (seq, sample) in rtts.iter_mut().enumerate() {
            request[0] = seq as u8;
            let before = Instant::now();
            timed(stream.write_all(&request)).await?;
            timed(stream.read_exact(&mut reply)).await?;
            *sample = u64::try_from(before.elapsed().as_nanos())?;
            ensure!(
                reply == request,
                "bad echo on connection {id}, request {seq}"
            );
        }
    }

    let finished = Instant::now();

    if load.traffic.is_some() && proxy_stream.is_none() {
        timed(stream.shutdown()).await?;
        ensure!(
            timed(stream.read(&mut [0])).await? == 0,
            "trailing proxy data"
        );
    }

    Ok(Sample {
        finished,
        blocks,
        rtts,
    })
}

async fn run(load: EchoLoad) -> Result<Value> {
    ensure!(load.payload_bytes > 0, "empty payload");
    let proxy_stream = load.traffic.filter(|t| t.profile.is_streaming());
    let is_streaming = load.streaming_echo || proxy_stream.is_some();
    let requests = load.requests_per_connection as usize;
    let mut samples = if is_streaming {
        Vec::new()
    } else {
        rtt_buffer(load.connections, requests)?
    };
    let mut socket = Value::Null;
    let mut tasks = JoinSet::new();
    let warm = (load.warmup_ms > 0).then(Gate::new);
    let gate = Gate::new();

    for id in 0..load.connections {
        let stream = connect(load.address).await?;

        if id == 0 {
            socket = sockets::client(&stream, libc::IPPROTO_TCP);
        }

        let rtts = if is_streaming {
            Vec::new()
        } else {
            let mut rtts = rtt_buffer(1, requests)?;
            rtts.resize(requests, 0);
            rtts
        };
        let warm = warm.as_ref().map(Gate::participant);
        tasks.spawn(client(load, id, stream, rtts, warm, gate.participant()));
    }

    if let Some(warm) = warm {
        warm.start(&mut tasks).await?;
    }

    let mut completed = Vec::with_capacity(load.connections);
    let start = gate.start(&mut tasks).await?;
    let mut end = start;
    let mut warmup_blocks = 0;

    while let Some(result) = tasks.join_next().await {
        let sample = result??;
        warmup_blocks += sample.blocks;
        end = end.max(sample.finished);
        completed.push(sample.rtts);
    }

    let elapsed = end - start;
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

    for mut rtts in completed {
        samples.append(&mut rtts);
    }

    let total_ns: u128 = samples.iter().copied().map(u128::from).sum();
    let [p50, p95, p99, p999] = rtt_percentiles_us(&mut samples)?;
    let max = samples
        .last()
        .ok_or_else(|| anyhow!("missing RTT samples"))?;

    Ok(json!({
        "socket": socket,
        "warmup_blocks": warmup_blocks,
        "requests": count,
        "elapsed_s": seconds,
        "requests_per_s": count as f64 / seconds,
        "payload_bytes_per_s_each_way": count as f64 * load.payload_bytes as f64 / seconds,
        "mean_rtt_us": total_ns as f64 / 1000. / count as f64,
        "p50_rtt_us": p50,
        "p95_rtt_us": p95,
        "p99_rtt_us": p99,
        "p999_rtt_us": p999,
        "max_rtt_us": *max as f64 / 1000.,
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

    use test_case::test_case;

    use super::{MAX_RTT_SAMPLES, rtt_buffer, rtt_percentiles_us, run};

    #[test]
    fn nearest_ranks_span_all_connections() -> Result<()> {
        let mut samples = rtt_buffer(2, 501)?;

        samples.extend((1..=1002_u64).rev().map(|index| index * 1000 + 250));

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

    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn single_echo_reports_max_at_every_percentile() -> Result<()> {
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

        let metrics = run(load).await?;
        peer.join().map_err(|_| anyhow!("peer panicked"))??;

        for key in RTT_KEYS {
            assert_eq!(metrics[key], metrics["max_rtt_us"]);
        }

        Ok(())
    }

    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn sends_all_chunks_before_waiting_for_echo() -> Result<()> {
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

        let metrics = run(load).await?;
        peer.join().map_err(|_| anyhow!("peer panicked"))??;
        assert_eq!(metrics["uploaded_bytes"], 65536);
        assert_eq!(metrics["downloaded_bytes"], 65536);

        for key in RTT_KEYS {
            assert!(metrics.get(key).is_none());
        }
        Ok(())
    }
}
