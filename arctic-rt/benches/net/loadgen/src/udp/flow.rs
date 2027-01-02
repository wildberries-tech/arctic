use std::time::Instant;

use anyhow::{Context, Result, bail};
use common::proto::{Command, Event, UdpFlow, WorkerReport};
use common::sockets;
use common::udp::{self, Counters, Receiver, snapshot, stream_packets, validate};
use serde_json::{Value, json};
use tokio::net::UdpSocket;
use tokio::sync::watch;
use tokio::task::{JoinSet, yield_now};
use tokio::time::sleep;

use crate::gate::{Gate, Participant};
use crate::{emit, report, timed};

use super::client_address;

async fn send(
    socket: UdpSocket,
    flow: UdpFlow,
    index: usize,
    warm: Participant,
    ready: Participant,
) -> Result<(u64, Instant)> {
    warm.wait().await?;
    udp::send(
        flow,
        index,
        async move |buf: Vec<u8>| Ok((timed(socket.send(&buf)).await?, buf)),
        async |delay| {
            sleep(delay).await;
            Ok(())
        },
        yield_now,
        async move |_| ready.wait().await,
    )
    .await
}

async fn receive(
    socket: UdpSocket,
    flow: UdpFlow,
    index: usize,
    ready: Participant,
    mut stop: watch::Receiver<()>,
) -> Result<(usize, Counters)> {
    let mut receiver = Receiver::new(flow, index);
    let mut buf = vec![0; flow.payload_bytes + 1];
    ready.wait().await?;

    loop {
        let n = tokio::select! {
            biased;
            _ = stop.changed() => break,
            result = socket.recv(&mut buf) => result?,
        };

        receiver.record(&buf[..n])?;
    }

    Ok((index, receiver.counters))
}

async fn sender(flow: UdpFlow, sockets: Vec<UdpSocket>) -> Result<Value> {
    let warm = Gate::new();
    let ready = Gate::new();
    let mut tasks = JoinSet::new();
    let mut sent = Vec::with_capacity(flow.streams);

    for (index, socket) in sockets.into_iter().enumerate() {
        sent.push(stream_packets(flow, index));
        tasks.spawn(send(
            socket,
            flow,
            index,
            warm.participant(),
            ready.participant(),
        ));
    }

    warm.start(&mut tasks).await?;
    let start = ready.start(&mut tasks).await?;
    let mut end = start;
    let mut warmup_sent = 0;

    while let Some(result) = tasks.join_next().await {
        let (warmup, finished) = result??;
        end = end.max(finished);
        warmup_sent += warmup;
    }

    Ok(json!({
        "warmup_sent": warmup_sent,
        "sent": flow.datagrams,
        "sent_per_stream": sent,
        "send_s": (end - start).as_secs_f64(),
    }))
}

async fn receiver(flow: UdpFlow, sockets: Vec<UdpSocket>) -> Result<Value> {
    let ready = Gate::new();
    let mut tasks = JoinSet::new();
    let (stop, _) = watch::channel(());

    for (index, socket) in sockets.into_iter().enumerate() {
        tasks.spawn(receive(
            socket,
            flow,
            index,
            ready.participant(),
            stop.subscribe(),
        ));
    }

    ready.start(&mut tasks).await?;
    emit(Event::Ready)?;

    // The controller sends `Command::Stop` after the sender finishes and the drain interval expires.
    tokio::select! {
        result = common::wait_for(Command::Stop) => result?,
        result = tasks.join_next() => {
            let task = result.context("missing UDP receiver")?;
            task??;
            bail!("UDP receiver exited unexpectedly");
        }
    }

    drop(stop);
    let mut counts = Vec::with_capacity(flow.streams);
    counts.resize_with(flow.streams, Counters::default);

    while let Some(result) = tasks.join_next().await {
        let (index, stats) = result??;
        counts[index] = stats;
    }

    Ok(snapshot(flow, &counts))
}

pub(super) async fn run(flow: UdpFlow) -> Result<WorkerReport> {
    validate(flow)?;
    let mut sockets = Vec::with_capacity(flow.streams);

    for index in 0..flow.streams {
        let local = client_address(flow.local, index)?;
        let peer = client_address(flow.peer, index)?;
        let socket = timed(UdpSocket::bind(local))
            .await
            .with_context(|| format!("binding {local}"))?;
        timed(socket.connect(peer)).await?;
        sockets.push(socket);
    }

    let first = sockets.first().context("missing UDP socket")?;
    let sample = sockets::sample(first);

    let mut metrics = if flow.is_sender {
        sender(flow, sockets).await?
    } else {
        receiver(flow, sockets).await?
    };

    metrics["socket"] = sample;
    Ok(report(metrics))
}

////////////////////////////////////////////////////////////////////////////////

#[cfg(test)]
mod tests {
    use std::time::{Duration, Instant};

    use anyhow::Result;
    use common::proto::{Burst, UdpFlow, WorkerReport};
    use tokio::net::UdpSocket;
    use tokio::time::timeout;

    use super::run;

    #[tokio::test]
    async fn warmup_has_a_distinct_tag_and_leaves_a_burst_gap() -> Result<()> {
        let peer = UdpSocket::bind("127.0.0.1:0").await?;

        let burst = Burst {
            size: 2,
            gap_us: 20_000,
        };

        let flow = UdpFlow {
            warmup_ms: 5,
            streams: 1,
            datagrams: 4,
            rate_pps: 0,
            payload_bytes: 8,
            tag: 42,
            is_sender: true,
            local: "127.0.0.1:0".parse()?,
            peer: peer.local_addr()?,
            burst: Some(burst),
        };

        let start = Instant::now();
        let WorkerReport(metrics) = run(flow).await?;
        assert!(start.elapsed() >= Duration::from_micros(2 * burst.gap_us));
        assert_eq!(metrics["sent"], 4);
        let warmup = metrics["warmup_sent"].as_u64().expect("warmup count");
        assert!((1..=2).contains(&warmup));

        let mut buf = [0; 8];

        for _ in 0..warmup {
            timeout(Duration::from_secs(1), peer.recv(&mut buf)).await??;
            assert_eq!(buf[..4], (flow.tag ^ (1 << 31)).to_be_bytes());
        }

        for seq in 0..flow.datagrams {
            timeout(Duration::from_secs(1), peer.recv(&mut buf)).await??;
            assert_eq!(buf[..4], flow.tag.to_be_bytes());
            assert_eq!(buf[4..], seq.to_be_bytes());
        }

        Ok(())
    }
}
