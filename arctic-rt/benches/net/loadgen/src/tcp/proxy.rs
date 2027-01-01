use std::time::{Duration, Instant};

use anyhow::{Result, ensure};
use common::proto::{EchoLoad, ProxyProfile, Traffic};
use common::proxy::{self, Peer};
use common::tcp::{is_streaming, payload_bytes};
use tokio::io::{AsyncReadExt, AsyncWriteExt};
use tokio::net::TcpStream;

use crate::timed;

pub(super) fn validate(load: EchoLoad, traffic: Traffic) -> Result<()> {
    traffic.validate()?;

    ensure!(
        !load.streaming_echo,
        "proxy traffic cannot use streaming echo"
    );

    ensure!(
        traffic.profile != ProxyProfile::HalfClose,
        "half-close requires TCP churn"
    );

    ensure!(
        load.payload_bytes == payload_bytes(traffic.profile),
        "payload size does not match proxy traffic"
    );

    ensure!(
        load.requests_per_connection == traffic.chunks,
        "proxy chunk count mismatch"
    );

    ensure!(
        load.warmup_ms == traffic.warmup_ms,
        "proxy warmup duration mismatch"
    );

    Ok(())
}

// Count one block per sequence number, even when both peers send it.
pub(super) async fn warm_up(
    traffic: Traffic,
    stream: &mut TcpStream,
    frame: &mut [u8],
) -> Result<u64> {
    if traffic.warmup_ms == 0 || traffic.profile == ProxyProfile::HalfClose {
        return Ok(0);
    }

    // Limit the planned read delay of a slow batch to 8 ms or one slow read.
    let batch = match traffic.profile {
        ProxyProfile::FullDuplex => 32,
        ProxyProfile::SlowClient | ProxyProfile::SlowUpstream => {
            (8_000 / traffic.slow_read_us.max(1)).clamp(1, 32) as u8
        }
        _ => 1,
    };

    let duration = Duration::from_millis(traffic.warmup_ms);
    let start = Instant::now();
    let mut blocks = 0;
    let mut ack = [0];

    loop {
        timed(stream.write_all(&[batch])).await?;

        if is_streaming(traffic.profile) {
            let batch_traffic = Traffic {
                chunks: u32::from(batch),
                ..traffic
            };

            proxy::exchange(batch_traffic, stream, Peer::Client, true).await?;
            timed(stream.read_exact(&mut ack)).await?;
            ensure!(ack == [batch], "invalid warmup batch acknowledgement");
        } else {
            frame.fill(0x55);
            timed(stream.write_all(frame)).await?;
            timed(stream.read_exact(frame)).await?;

            ensure!(
                frame.iter().all(|&byte| byte == 0x55),
                "invalid warmup echo"
            );
        }

        blocks += u64::from(batch);

        if start.elapsed() >= duration {
            break;
        }
    }

    // A zero count ends warmup. Wait until the upstream has consumed it.
    timed(stream.write_all(&[0])).await?;
    timed(stream.read_exact(&mut ack)).await?;
    ensure!(ack == [0], "invalid warmup end acknowledgement");
    Ok(blocks)
}

pub(super) async fn stream(traffic: Traffic, stream: &mut TcpStream) -> Result<()> {
    timed(stream.write_all(b"S")).await?;
    proxy::exchange(traffic, stream, Peer::Client, false).await?;

    // The acknowledgement proves the upstream consumed the upload, not just the proxy.
    let mut ack = [0];
    timed(stream.read_exact(&mut ack)).await?;
    ensure!(ack == *b"K", "invalid upstream acknowledgement");

    ensure!(
        timed(stream.read(&mut ack)).await? == 0,
        "trailing upstream data"
    );

    Ok(())
}
