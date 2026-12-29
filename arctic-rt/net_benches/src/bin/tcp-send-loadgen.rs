use std::time::Instant;

use anyhow::{Context, Result, ensure};
use net_benches::loadgen::{Gate, Participant, connect, run_loadgen, timed};
use net_benches::{SendLoad, sockets};
use serde_json::{Value, json};
use tokio::io::{AsyncRead, AsyncReadExt, AsyncWriteExt};
use tokio::task::JoinSet;

fn main() -> Result<()> {
    run_loadgen(run)
}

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

async fn run(load: SendLoad) -> Result<Value> {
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

    let socket = sockets::client(&first, libc::IPPROTO_TCP);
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

    Ok(json!({
        "socket": socket, "received_bytes": load.connections * load.bytes_per_connection,
        "elapsed_s": elapsed.as_secs_f64(), "warmup_bytes": warmup_bytes,
    }))
}
