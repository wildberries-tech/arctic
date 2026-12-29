use std::io::{self, Read, Write};
use std::net::{Shutdown, TcpListener, TcpStream};
use std::sync::atomic::{AtomicU64, Ordering};
use std::thread::Builder;

use anyhow::{Result, ensure};
use net_benches::traffic::{PendingRequest, configure};
use net_benches::{HalfClose, ProxyProfile, Traffic, Upstream, parameters, sockets};
use serde_json::json;

static ACCEPTED: AtomicU64 = AtomicU64::new(0);

fn main() -> Result<()> {
    let Upstream { address, traffic } = parameters()?;
    let listener = TcpListener::bind(address)?;
    let socket = sockets::bound(libc::IPPROTO_TCP);

    Builder::new().spawn(move || {
        for incoming in listener.incoming() {
            let stream = match incoming {
                Ok(stream) => stream,
                Err(error) => {
                    eprintln!("upstream accept failed: {error}");
                    break;
                }
            };

            ACCEPTED.fetch_add(1, Ordering::Relaxed);

            let task = Builder::new().spawn(move || {
                if let Err(error) = handle(stream, traffic) {
                    eprintln!("upstream connection failed: {error:#}");
                }
            });

            if let Err(error) = task {
                eprintln!("upstream worker failed: {error}");
            }
        }
    })?;

    writeln!(io::stdout(), "READY")?;
    io::stdout().flush()?;

    let _ = io::stdin().read(&mut [0])?;
    let report = json!({"accepted": ACCEPTED.load(Ordering::Relaxed), "socket": socket});
    writeln!(io::stdout(), "{report}")?;
    Ok(())
}

fn handle(mut stream: TcpStream, traffic: Traffic) -> Result<()> {
    configure(&stream)?;

    if traffic.profile == ProxyProfile::HalfClose {
        let spec = HalfClose::PROXY;
        let mut request = PendingRequest::new(spec);
        let mut buffer = [0; 16 * 1024];

        loop {
            let n = stream.read(&mut buffer)?;

            if n == 0 {
                break;
            }

            request.consume(&buffer[..n])?;
        }

        buffer.fill(request.finish()?);
        let mut remaining = spec.response_bytes;

        while remaining > 0 {
            let n = remaining.min(buffer.len());
            stream.write_all(&buffer[..n])?;
            remaining -= n;
        }

        stream.shutdown(Shutdown::Write)?;
        return Ok(());
    }

    stream.write_all(b"R")?;
    traffic.warmup_upstream(&stream)?;

    if traffic.profile.is_streaming() {
        return traffic.upstream(&stream);
    }

    let mut frame = vec![0; traffic.profile.payload_bytes()];

    for _ in 0..traffic.chunks {
        stream.read_exact(&mut frame)?;
        stream.write_all(&frame)?;
    }

    // Let the client initiate close so TIME_WAIT stays off the proxy's listening port.
    ensure!(stream.read(&mut [0])? == 0, "trailing request data");
    Ok(())
}

////////////////////////////////////////////////////////////////////////////////

#[cfg(test)]
mod tests {
    use std::net::TcpListener;

    use anyhow::Result;
    use net_benches::loadgen::{connect, timed};
    use net_benches::{ProxyProfile, Traffic};
    use test_case::test_case;
    use tokio::io::{AsyncReadExt, AsyncWriteExt};
    use tokio::task::spawn_blocking;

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

        let listener = TcpListener::bind("127.0.0.1:0")?;
        let mut client = connect(listener.local_addr()?).await?;

        let worker = spawn_blocking(move || {
            let (server, _) = listener.accept()?;
            handle(server, traffic)
        });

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
