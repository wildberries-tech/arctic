use anyhow::{Context, Result, ensure};
use common::proto::{Command, Event, ProxyProfile, Traffic, Upstream, WorkerReport};
use common::proxy::{self, Peer};
use common::tcp::{PROXY_HALF_CLOSE, PendingRequest, is_streaming, payload_bytes};
use common::{sockets, timed};
use serde_json::json;
use tokio::io::{AsyncReadExt, AsyncWriteExt};
use tokio::net::{TcpListener, TcpStream};
use tokio::runtime::Handle;
use tokio::task::JoinSet;

use crate::emit;

/// The controller sends `Command::Stop` after the proxy has finished forwarding traffic.
pub async fn run(params: Upstream) -> Result<WorkerReport> {
    params.traffic.validate()?;
    let listener = TcpListener::bind(params.address).await?;
    let socket = sockets::sample(&listener);
    let mut terminate = std::pin::pin!(common::wait_for(Command::Stop));
    let mut tasks = JoinSet::new();
    let mut accepted = 0_u64;
    emit(Event::Ready)?;

    loop {
        tokio::select! {
            result = &mut terminate => {
                result?;
                break;
            }
            result = listener.accept() => {
                let (stream, peer) = result?;
                accepted += 1;

                tasks.spawn(async move {
                    handle(stream, params.traffic).await.with_context(|| format!("upstream connection from {peer}"))
                });
            }
            Some(task) = tasks.join_next(), if !tasks.is_empty() => task??,
        }
    }

    tasks.shutdown().await;

    Ok(WorkerReport(json!({
        "accepted": accepted,
        "upstream_threads": Handle::current().metrics().num_workers(),
        "socket": socket,
    })))
}

async fn handle(mut stream: TcpStream, traffic: Traffic) -> Result<()> {
    stream.set_nodelay(true)?;

    if traffic.profile == ProxyProfile::HalfClose {
        return half_close(&mut stream).await;
    }

    let streaming = is_streaming(traffic.profile);

    let mut frame = if streaming {
        Vec::new()
    } else {
        vec![0; payload_bytes(traffic.profile)]
    };

    timed(stream.write_all(b"R")).await?;

    if traffic.warmup_ms > 0 {
        warm_up(&mut stream, traffic, &mut frame).await?;
    }

    if streaming {
        ensure!(
            timed(stream.read_u8()).await? == b'S',
            "invalid stream command"
        );
        proxy::exchange(traffic, &mut stream, Peer::Upstream, false).await?;
    } else {
        for _ in 0..traffic.chunks {
            timed(stream.read_exact(&mut frame)).await?;
            timed(stream.write_all(&frame)).await?;
        }
    }

    // Wait for the client's FIN before acknowledging the complete upload.
    ensure!(
        timed(stream.read(&mut [0])).await? == 0,
        "trailing client data"
    );

    if streaming {
        timed(stream.write_all(b"K")).await?;
    }
    timed(stream.shutdown()).await
}

async fn warm_up(stream: &mut TcpStream, traffic: Traffic, frame: &mut [u8]) -> Result<()> {
    loop {
        let batch = timed(stream.read_u8()).await?;

        if batch == 0 {
            return timed(stream.write_u8(0)).await;
        }

        if is_streaming(traffic.profile) {
            let batch_traffic = Traffic {
                chunks: batch.into(),
                ..traffic
            };

            proxy::exchange(batch_traffic, stream, Peer::Upstream, true).await?;
            timed(stream.write_u8(batch)).await?;
        } else {
            ensure!(batch == 1, "invalid warmup echo count");
            timed(stream.read_exact(frame)).await?;
            timed(stream.write_all(frame)).await?;
        }
    }
}

async fn half_close(stream: &mut TcpStream) -> Result<()> {
    let mut request = PendingRequest::new(PROXY_HALF_CLOSE);
    let mut buffer = vec![0; 16 * 1024];

    loop {
        let n = timed(stream.read(&mut buffer)).await?;

        if n == 0 {
            break;
        }

        request.consume(&buffer[..n])?;
    }

    buffer.fill(request.finish()?);
    let mut remaining = PROXY_HALF_CLOSE.response_bytes;

    while remaining > 0 {
        let n = remaining.min(buffer.len());
        timed(stream.write_all(&buffer[..n])).await?;
        remaining -= n;
    }

    timed(stream.shutdown()).await
}

////////////////////////////////////////////////////////////////////////////////

#[cfg(test)]
mod tests {
    use std::time::Duration;

    use anyhow::Result;
    use common::proto::{ChurnLoad, EchoLoad, ProxyProfile, Traffic, WorkerReport};
    use common::tcp::{PROXY_HALF_CLOSE, payload_bytes};
    use loadgen::tcp;
    use test_case::test_case;
    use tokio::io::{AsyncReadExt, AsyncWriteExt};
    use tokio::net::{TcpListener, TcpStream};
    use tokio::time::timeout;

    use super::handle;

    async fn exchange(profile: ProxyProfile, warmup_ms: u64) -> Result<WorkerReport> {
        let listener = TcpListener::bind("127.0.0.1:0").await?;

        let traffic = Traffic {
            profile,
            chunks: 3,
            warmup_ms,
            slow_read_us: 100,
        };

        let load = EchoLoad {
            address: listener.local_addr()?,
            connections: 1,
            requests_per_connection: traffic.chunks,
            payload_bytes: payload_bytes(profile),
            streaming_echo: false,
            warmup_ms,
            traffic: Some(traffic),
        };

        let peer = async {
            let (stream, _) = listener.accept().await?;
            handle(stream, traffic).await
        };

        let test = async { tokio::try_join!(tcp::echo(load), peer) };
        let (report, ()) = timeout(Duration::from_secs(3), test).await??;
        let blocks = report.0["warmup_blocks"].as_u64().expect("warmup count");
        assert_eq!(blocks > 0, warmup_ms > 0);
        Ok(report)
    }

    #[test_case(ProxyProfile::SmallPackets, 0)]
    #[test_case(ProxyProfile::SmallPackets, 2)]
    #[test_case(ProxyProfile::LargePackets, 2)]
    #[tokio::test]
    async fn round_trips(profile: ProxyProfile, warmup_ms: u64) -> Result<()> {
        let WorkerReport(metrics) = exchange(profile, warmup_ms).await?;
        assert_eq!(metrics["requests"], 3);
        Ok(())
    }

    #[test_case(ProxyProfile::FullDuplex, 0, 49152, 49152)]
    #[test_case(ProxyProfile::FullDuplex, 2, 49152, 49152)]
    #[test_case(ProxyProfile::SlowClient, 2, 0, 49152)]
    #[test_case(ProxyProfile::SlowUpstream, 2, 49152, 0)]
    #[tokio::test]
    async fn stream_directions(
        profile: ProxyProfile,
        warmup_ms: u64,
        upload: u64,
        download: u64,
    ) -> Result<()> {
        let WorkerReport(metrics) = exchange(profile, warmup_ms).await?;
        assert_eq!(metrics["uploaded_bytes"], upload);
        assert_eq!(metrics["downloaded_bytes"], download);
        Ok(())
    }

    #[tokio::test]
    async fn half_close_cycles() -> Result<()> {
        let listener = TcpListener::bind("127.0.0.1:0").await?;

        let traffic = Traffic {
            profile: ProxyProfile::HalfClose,
            warmup_ms: 0,
            slow_read_us: 0,
            chunks: 2,
        };

        let load = ChurnLoad {
            address: listener.local_addr()?,
            connections: 1,
            cycles_per_client: traffic.chunks,
            payload_bytes: PROXY_HALF_CLOSE.request_bytes,
            response_bytes: Some(PROXY_HALF_CLOSE.response_bytes),
            is_abrupt: false,
            warmup_ms: 0,
        };

        let peer = async {
            for _ in 0..traffic.chunks {
                let (stream, _) = listener.accept().await?;
                handle(stream, traffic).await?;
            }

            Ok(())
        };

        let test = async { tokio::try_join!(tcp::churn(load), peer) };
        let (WorkerReport(metrics), ()) = timeout(Duration::from_secs(3), test).await??;
        assert_eq!(metrics["completed_connections"], 2);
        assert_eq!(metrics["errors"], 0);
        Ok(())
    }

    #[tokio::test]
    async fn truncated_half_close_produces_no_response() -> Result<()> {
        let listener = TcpListener::bind("127.0.0.1:0").await?;
        let mut client = TcpStream::connect(listener.local_addr()?).await?;
        let (mut stream, _) = listener.accept().await?;
        client.write_all(b"x").await?;
        client.shutdown().await?;

        let error = super::half_close(&mut stream)
            .await
            .expect_err("short request");

        assert_eq!(error.to_string(), "truncated half-close request");
        drop(stream);
        assert_eq!(client.read(&mut [0]).await?, 0);
        Ok(())
    }
}
