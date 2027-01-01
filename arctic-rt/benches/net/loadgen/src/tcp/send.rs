use std::time::Instant;

use anyhow::{Context, Result, ensure};
use common::proto::{SendLoad, WorkerReport};
use common::sockets;
use common::tcp::validate_send;
use serde_json::json;
use tokio::io::{AsyncRead, AsyncReadExt, AsyncWriteExt};
use tokio::task::JoinSet;

use crate::gate::{Gate, Participant};
use crate::{report, timed};

use super::connect;

async fn drain_warmup(
    stream: &mut (impl AsyncRead + Unpin),
    buffer: &mut [u8],
    expected: &[u8],
) -> Result<u64> {
    let mut bytes = 0;

    loop {
        let n = timed(stream.read(buffer)).await?;
        ensure!(n > 0, "EOF before warmup marker");

        // Only 0x5a precedes R. No timed data can follow it until we send S.
        let is_ready = buffer[n - 1] == b'R';
        let payload = n - usize::from(is_ready);

        ensure!(
            buffer[..payload] == expected[..payload],
            "invalid warmup payload"
        );

        bytes += payload as u64;

        if is_ready {
            return Ok(bytes);
        }
    }
}

async fn receive(
    mut stream: impl AsyncRead + Unpin,
    participant: Participant,
    has_warmup: bool,
    mut remaining: usize,
) -> Result<(Instant, u64)> {
    let mut buffer = vec![0; 65536];
    let expected = vec![0x5a; buffer.len()];

    let warmup_bytes = if has_warmup {
        drain_warmup(&mut stream, &mut buffer, &expected).await?
    } else {
        0
    };

    participant.wait().await?;

    while remaining > 0 {
        let n = remaining.min(buffer.len());
        timed(stream.read_exact(&mut buffer[..n])).await?;
        ensure!(buffer[..n] == expected[..n], "invalid payload");
        remaining -= n;
    }

    let finished = Instant::now();
    let n = timed(stream.read(&mut [0])).await?;
    ensure!(n == 0, "unexpected trailing bytes");
    Ok((finished, warmup_bytes))
}

pub(super) async fn run(load: SendLoad) -> Result<WorkerReport> {
    let received_bytes = validate_send(
        load.connections,
        load.bytes_per_connection,
        load.payload_bytes,
    )?;

    let mut streams = Vec::with_capacity(load.connections);

    for _ in 0..load.connections {
        streams.push(connect(load.address).await?);
    }

    let mut streams = streams.into_iter();
    let mut first = streams.next().context("no TCP streams")?;
    let has_warmup = load.warmup_ms > 0;

    if !has_warmup {
        let mut token = [0];
        timed(first.read_exact(&mut token)).await?;
        ensure!(token == *b"R", "invalid ready handshake");
    }

    let socket = sockets::sample(&first);
    let (reader, mut control) = first.into_split();
    let gate = Gate::new();
    let mut tasks = JoinSet::new();
    let bytes = load.bytes_per_connection;
    tasks.spawn(receive(reader, gate.participant(), has_warmup, bytes));

    for stream in streams {
        tasks.spawn(receive(stream, gate.participant(), has_warmup, bytes));
    }

    if has_warmup {
        timed(control.write_all(b"W")).await?;
    }

    gate.start(&mut tasks).await?;
    let start = Instant::now();
    timed(control.write_all(b"S")).await?;
    let mut last = start;
    let mut warmup_bytes = 0;

    while let Some(result) = tasks.join_next().await {
        let (finished, bytes) = result??;
        last = last.max(finished);
        warmup_bytes += bytes;
    }

    let elapsed = last.duration_since(start);

    Ok(report(json!({
        "socket": socket,
        "received_bytes": received_bytes,
        "elapsed_s": elapsed.as_secs_f64(),
        "warmup_bytes": warmup_bytes,
    })))
}

////////////////////////////////////////////////////////////////////////////////

#[cfg(test)]
mod tests {
    use std::time::Duration;

    use anyhow::Result;
    use common::proto::{SendLoad, SendMode, WorkerReport};
    use tokio::io::{AsyncReadExt, AsyncWriteExt};
    use tokio::net::TcpListener;
    use tokio::time::timeout;

    use super::run;

    #[tokio::test]
    async fn drains_every_stream_before_starting() -> Result<()> {
        let listener = TcpListener::bind("127.0.0.1:0").await?;

        let load = SendLoad {
            address: listener.local_addr()?,
            connections: 2,
            payload_bytes: 8,
            bytes_per_connection: 16,
            warmup_ms: 1,
            mode: SendMode::SendZc,
        };

        let peer = async {
            let (mut first, _) = listener.accept().await?;
            let (mut second, _) = listener.accept().await?;
            assert_eq!(first.read_u8().await?, b'W');
            first.write_all(b"ZZR").await?;
            second.write_all(b"ZZZ").await?;
            second.write_all(b"R").await?;
            assert_eq!(first.read_u8().await?, b'S');
            first.write_all(&[0x5a; 16]).await?;
            second.write_all(&[0x5a; 16]).await?;
            Ok(())
        };

        let test = async { tokio::try_join!(run(load), peer) };
        let (WorkerReport(metrics), ()) = timeout(Duration::from_secs(2), test).await??;
        assert_eq!(metrics["received_bytes"], 32);
        assert_eq!(metrics["warmup_bytes"], 5);
        Ok(())
    }
}
