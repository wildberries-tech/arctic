use std::time::{Duration, Instant};

use anyhow::{Context, Result, bail};
use async_channel::{Receiver, Sender, bounded, unbounded};
use common::proto::{UdpFlow, WorkerReport};
use common::udp::{
    self, Counters, Receiver as PacketReceiver, client_address, snapshot, stream_packets,
};
use futures_lite::future;
use serde_json::json;

use crate::control::{bound, ready};

#[derive(Debug)]
enum Event {
    Ready(u64),
    Sent(Instant),
    Received(usize, Counters),
}

#[derive(Debug)]
pub struct Stream {
    flow: UdpFlow,
    index: usize,
    start: Receiver<Instant>,
    events: Sender<Result<Event>>,
}

impl Stream {
    pub async fn run(
        self,
        transfer: impl AsyncFn(Vec<u8>) -> Result<(usize, Vec<u8>)>,
        sleep: impl AsyncFn(Duration) -> Result<()>,
    ) {
        let result = if self.flow.is_sender {
            self.send(transfer, sleep).await
        } else {
            self.receive(&transfer).await
        };

        let result = result.with_context(|| format!("UDP stream {}", self.index));
        let _ = self.events.send(result).await;
    }

    async fn send(
        &self,
        transfer: impl AsyncFn(Vec<u8>) -> Result<(usize, Vec<u8>)>,
        sleep: impl AsyncFn(Duration) -> Result<()>,
    ) -> Result<Event> {
        self.start.recv().await?;

        let ready = async |warmup| {
            self.events.send(Ok(Event::Ready(warmup))).await?;
            Ok(self.start.recv().await?)
        };

        let (_, finished) = udp::send(
            self.flow,
            self.index,
            transfer,
            sleep,
            future::yield_now,
            ready,
        )
        .await?;

        Ok(Event::Sent(finished))
    }

    async fn receive(
        &self,
        transfer: &impl AsyncFn(Vec<u8>) -> Result<(usize, Vec<u8>)>,
    ) -> Result<Event> {
        let mut receiver = PacketReceiver::new(self.flow, self.index);
        let mut buffer = vec![0; self.flow.payload_bytes + 1];
        self.events.send(Ok(Event::Ready(0))).await?;

        let receive = async {
            loop {
                let (n, returned) = transfer(buffer).await?;
                receiver.record(&returned[..n])?;
                buffer = returned;
            }
        };

        // The controller stops all streams together after draining in-flight datagrams.
        let stop = async {
            self.start.recv().await?;
            Ok::<_, anyhow::Error>(())
        };

        future::or(stop, receive).await?;
        Ok(Event::Received(self.index, receiver.counters))
    }
}

pub async fn run(
    flow: UdpFlow,
    spawn: impl AsyncFn(UdpFlow, Stream) -> Result<()>,
) -> Result<WorkerReport> {
    let (events, incoming) = unbounded();
    let mut starts = Vec::with_capacity(flow.streams);
    let epoch = Instant::now();

    for index in 0..flow.streams {
        let endpoint = UdpFlow {
            local: client_address(flow.local, index)?,
            peer: client_address(flow.peer, index)?,
            ..flow
        };

        let (signal, start) = bounded(1);

        let stream = Stream {
            flow: endpoint,
            index,
            start,
            events: events.clone(),
        };

        spawn(endpoint, stream)
            .await
            .with_context(|| format!("binding {}", endpoint.local))?;

        starts.push(signal);
    }

    drop(events);
    let socket = bound(libc::IPPROTO_UDP);

    if flow.is_sender {
        for signal in &starts {
            signal.send(epoch).await?;
        }
    }

    let mut warmup_sent = 0;

    for _ in 0..flow.streams {
        let Event::Ready(warmup) = incoming.recv().await?? else {
            bail!("UDP stream finished before start");
        };

        warmup_sent += warmup;
    }

    if !flow.is_sender {
        let failed = async {
            incoming.recv().await??;
            bail!("UDP receiver exited unexpectedly");
        };

        future::or(ready()?, failed).await?;

        for signal in starts {
            signal.send(epoch).await?;
        }

        let mut counts = Vec::with_capacity(flow.streams);
        counts.resize_with(flow.streams, Counters::default);

        for _ in 0..flow.streams {
            let Event::Received(index, stats) = incoming.recv().await?? else {
                bail!("expected UDP receiver report");
            };

            counts[index] = stats;
        }

        let mut metrics = snapshot(flow, &counts);
        metrics["socket"] = socket;
        return Ok(WorkerReport(metrics));
    }

    let sent: Vec<_> = (0..flow.streams).map(|i| stream_packets(flow, i)).collect();
    let start = Instant::now();

    for signal in starts {
        signal.send(start).await?;
    }

    let mut end = start;

    for _ in 0..flow.streams {
        let Event::Sent(finished) = incoming.recv().await?? else {
            bail!("duplicate UDP readiness signal");
        };

        end = end.max(finished);
    }

    let report = json!({
        "warmup_sent": warmup_sent, "sent": flow.datagrams, "sent_per_stream": sent,
        "send_s": (end - start).as_secs_f64(), "socket": socket,
    });

    Ok(WorkerReport(report))
}
