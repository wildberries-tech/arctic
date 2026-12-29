use std::io::{self, Read, Write};
use std::sync::atomic::{AtomicU64, Ordering};

use anyhow::{Result, ensure};
use net_benches::loadgen::{timed, worker_runtime};
use net_benches::traffic::PendingRequest;
use net_benches::{HalfClose, ProxyProfile, Traffic, Upstream, parameters, sockets};
use serde_json::json;
use tokio::io::{AsyncReadExt, AsyncWriteExt};
use tokio::net::{TcpListener, TcpStream};

static ACCEPTED: AtomicU64 = AtomicU64::new(0);

fn main() -> Result<()> {
    let Upstream {
        address,
        traffic,
        upstream_threads,
    } = parameters()?;

    let runtime = worker_runtime(upstream_threads, "scenarios.tcp_proxy.upstream_threads")?;
    let listener = runtime.block_on(TcpListener::bind(address))?;
    let socket = sockets::bound(libc::IPPROTO_TCP);

    runtime.spawn(async move {
        loop {
            let stream = match listener.accept().await {
                Ok((stream, _)) => stream,
                Err(error) => {
                    eprintln!("upstream accept failed: {error}");
                    break;
                }
            };

            ACCEPTED.fetch_add(1, Ordering::Relaxed);

            tokio::spawn(async move {
                if let Err(error) = handle(stream, traffic).await {
                    eprintln!("upstream connection failed: {error:#}");
                }
            });
        }
    });

    writeln!(io::stdout(), "READY")?;
    io::stdout().flush()?;

    let _ = io::stdin().read(&mut [0])?;

    let report = json!({
        "accepted": ACCEPTED.load(Ordering::Relaxed),
        "upstream_threads": runtime.metrics().num_workers(),
        "socket": socket,
    });

    writeln!(io::stdout(), "{report}")?;
    Ok(())
}

async fn handle(mut stream: TcpStream, traffic: Traffic) -> Result<()> {
    stream.set_nodelay(true)?;

    if traffic.profile == ProxyProfile::HalfClose {
        let spec = HalfClose::PROXY;
        let mut request = PendingRequest::new(spec);
        let mut buffer = vec![0; 16 * 1024];

        loop {
            let n = timed(stream.read(&mut buffer)).await?;

            if n == 0 {
                break;
            }

            request.consume(&buffer[..n])?;
        }

        buffer.fill(request.finish()?);
        let mut remaining = spec.response_bytes;

        while remaining > 0 {
            let n = remaining.min(buffer.len());
            timed(stream.write_all(&buffer[..n])).await?;
            remaining -= n;
        }

        timed(stream.shutdown()).await?;
        return Ok(());
    }

    timed(stream.write_all(b"R")).await?;
    traffic.warmup_upstream(&mut stream).await?;

    if traffic.profile.is_streaming() {
        return traffic.upstream(&mut stream).await;
    }

    let mut frame = vec![0; traffic.profile.payload_bytes()];

    for _ in 0..traffic.chunks {
        timed(stream.read_exact(&mut frame)).await?;
        timed(stream.write_all(&frame)).await?;
    }

    // Let the client initiate close so TIME_WAIT stays off the proxy's listening port.
    ensure!(
        timed(stream.read(&mut [0])).await? == 0,
        "trailing request data"
    );

    Ok(())
}

////////////////////////////////////////////////////////////////////////////////

#[cfg(test)]
mod tests {

    use anyhow::Result;
    use net_benches::loadgen::{connect, timed};
    use net_benches::{ProxyProfile, Traffic};
    use test_case::test_case;
    use tokio::io::{AsyncReadExt, AsyncWriteExt};
    use tokio::net::TcpListener;

    use super::handle;

    #[test_case(ProxyProfile::SmallPackets, 1)]
    #[test_case(ProxyProfile::LargePackets, 1)]
    #[test_case(ProxyProfile::FullDuplex, 1)]
    #[test_case(ProxyProfile::SlowClient, 1)]
    #[test_case(ProxyProfile::SlowUpstream, 1)]
    #[test_case(ProxyProfile::FullDuplex, 0)]
    #[test_case(ProxyProfile::SmallPackets, 0)]
    #[tokio::test]
    async fn measured_protocol_after_warmup(profile: ProxyProfile, warmup_ms: u64) -> Result<()> {
        let traffic = Traffic {
            profile,
            warmup_ms,
            slow_read_us: 100,
            chunks: 2,
        };

        let listener = TcpListener::bind("127.0.0.1:0").await?;
        let mut client = connect(listener.local_addr()?).await?;

        let (server, _) = listener.accept().await?;
        let worker = tokio::spawn(handle(server, traffic));

        let mut ready = [0];
        timed(client.read_exact(&mut ready)).await?;
        assert_eq!(ready, *b"R");

        let blocks = traffic.warmup_client(&mut client).await?;
        assert_eq!(blocks > 0, warmup_ms > 0);

        if profile.is_streaming() {
            traffic.client(&mut client).await?;
        } else {
            let frame = vec![0x42; profile.payload_bytes()];
            let mut reply = vec![0; frame.len()];

            for _ in 0..traffic.chunks {
                timed(client.write_all(&frame)).await?;
                timed(client.read_exact(&mut reply)).await?;
                assert_eq!(reply, frame);
            }

            timed(client.shutdown()).await?;
            assert_eq!(timed(client.read(&mut ready)).await?, 0);
        }

        worker.await?
    }
}
