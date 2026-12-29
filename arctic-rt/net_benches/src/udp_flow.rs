use std::io::{self, Read, Write};
use std::process;
use std::sync::Arc;
use std::sync::atomic::{AtomicU64, Ordering};
use std::thread::Builder;
use std::time::{Duration, Instant};

use anyhow::{Context, Result, ensure};
use serde_json::{Value, json};
use smol::channel::{self, Receiver, Sender};
use smol::future;

use crate::{Burst, Runtime, UdpFlow, client_address, sockets};

#[derive(Debug)]
struct SequenceSet {
    words: Vec<u64>,
    count: u32,
}

impl SequenceSet {
    fn new(count: u32) -> Self {
        Self {
            words: vec![0; count.div_ceil(64) as usize],
            count,
        }
    }

    fn insert(&mut self, seq: u32) -> Result<bool> {
        ensure!(seq < self.count, "UDP sequence out of range");
        let word = &mut self.words[(seq / 64) as usize];
        let bit = 1u64 << (seq % 64);
        let is_new = *word & bit == 0;
        *word |= bit;
        Ok(is_new)
    }
}

#[derive(Debug)]
struct BurstCounts {
    size: u32,
    received: Vec<u32>,
}

impl BurstCounts {
    fn new(burst: Burst, count: u32) -> Self {
        Self {
            size: burst.size,
            received: vec![0; count as usize],
        }
    }

    // Only unique, in-range sequences reach this point. Arrival order is irrelevant.
    fn completes_burst(&mut self, seq: u32) -> bool {
        let count = &mut self.received[(seq / self.size) as usize];
        *count += 1;
        *count == self.size
    }
}

async fn warm_up(
    sleep: &impl AsyncFn(Duration) -> Result<()>,
    streams: usize,
    mut buf: Vec<u8>,
    tag: u32,
    duration: Duration,
    burst: Option<Burst>,
    transfer: &impl AsyncFn(Vec<u8>) -> Result<(usize, Vec<u8>)>,
) -> Result<(u64, Vec<u8>)> {
    if duration.is_zero() {
        return Ok((0, buf));
    }

    // Adjacent tags are reserved for successive runs on the same port.
    buf[..4].copy_from_slice(&(tag ^ (1 << 31)).to_be_bytes());
    let size = buf.len();
    let gap = burst.map_or(Duration::ZERO, |b| Duration::from_micros(b.gap_us));
    let mut sent = 0u64;
    let mut in_burst = 0u64;
    let start = Instant::now();

    // One-way traffic has no backpressure. Limit both packets and bytes per millisecond.
    let batch = (32 * 1024 / size).clamp(1, 32).div_ceil(streams) as u64;
    let pause = Duration::from_millis(1);
    let mut window = start;

    loop {
        buf[4..8].copy_from_slice(&(sent as u32).to_be_bytes());
        let (n, returned) = transfer(buf).await?;
        ensure!(n == size, "short UDP warmup send");
        buf = returned;
        sent += 1;
        in_burst += 1;

        let mut delay = Duration::ZERO;

        if burst.is_some_and(|b| in_burst == u64::from(b.size)) {
            in_burst = 0;
            delay = gap;
        }

        let is_batch_end = sent.is_multiple_of(batch);

        if is_batch_end {
            delay = delay.max(pause.saturating_sub(window.elapsed()));
        }

        // Leave room to drain the last batch, even if the deadline cuts a burst short.
        let drain = pause.max(gap);

        if start.elapsed().saturating_add(delay) >= duration {
            sleep(drain).await?;
            break;
        }

        if !delay.is_zero() {
            sleep(delay).await?;

            if start.elapsed() >= duration {
                sleep(drain.saturating_sub(delay)).await?;
                break;
            }
        }

        if is_batch_end {
            window = Instant::now();
        }
    }

    Ok((sent, buf))
}

// Each socket owns its sequence space. Split whole bursts, not individual burst packets.
fn stream_packets(flow: UdpFlow, index: usize) -> u32 {
    let batch = flow.burst.map_or(1, |b| b.size);
    let batches = flow.datagrams / batch;
    let streams = flow.streams as u32;
    (batches / streams + u32::from((index as u32) < batches % streams)) * batch
}

#[derive(Debug, Default)]
struct Counters {
    received: AtomicU64,
    duplicates: AtomicU64,
    complete: AtomicU64,
    first_ns: AtomicU64,
    last_ns: AtomicU64,
}

#[derive(Debug)]
enum Event {
    Ready(u64),
    Finished(Instant),
}

#[derive(Debug)]
pub struct Stream {
    runtime: Runtime,
    flow: UdpFlow,
    index: usize,
    epoch: Instant,
    counters: Arc<Counters>,
    start: Receiver<Instant>,
    events: Sender<Result<Event>>,
}

impl Stream {
    pub async fn run(self, transfer: impl AsyncFn(Vec<u8>) -> Result<(usize, Vec<u8>)>) {
        let runtime = self.runtime;
        self.run_with_timer(transfer, async move |delay| sleep(runtime, delay).await)
            .await;
    }

    // Local server timers can hold non-Send state. Keep them out of the Tokio load generator.
    pub async fn run_with_timer(
        self,
        transfer: impl AsyncFn(Vec<u8>) -> Result<(usize, Vec<u8>)>,
        sleep: impl AsyncFn(Duration) -> Result<()>,
    ) {
        let result = if self.flow.is_sender {
            self.send(&transfer, &sleep).await
        } else {
            self.receive(&transfer).await
        };

        let result = result.with_context(|| format!("UDP stream {}", self.index));
        let _ = self.events.send(result).await;
    }

    async fn send(
        &self,
        transfer: &impl AsyncFn(Vec<u8>) -> Result<(usize, Vec<u8>)>,
        sleep: &impl AsyncFn(Duration) -> Result<()>,
    ) -> Result<Event> {
        let flow = self.flow;
        let size = flow.payload_bytes;
        let duration = Duration::from_millis(flow.warmup_ms);
        let buf = vec![0x5a; size];
        self.start.recv().await?;

        let (warmup, mut buf) = warm_up(
            sleep,
            flow.streams,
            buf,
            flow.tag,
            duration,
            flow.burst,
            transfer,
        )
        .await?;

        buf[..4].copy_from_slice(&flow.tag.to_be_bytes());
        let batch = flow.burst.map_or(1, |b| b.size);
        let packets = stream_packets(flow, self.index);
        self.events.send(Ok(Event::Ready(warmup))).await?;
        let start = self.start.recv().await?;
        let mut earliest = start;

        for first in (0..packets).step_by(batch as usize) {
            // Interleave the streams on one absolute schedule. A slow send does not shift
            // all later deadlines. Burst pacing delays only the start of a whole batch.
            if flow.rate_pps > 0 {
                // Earn the whole batch before sending it, including the first one.
                let due = u64::from(first) * flow.streams as u64
                    + (self.index as u64 + 1) * u64::from(batch);

                let offset = Duration::from_nanos(due * 1_000_000_000 / flow.rate_pps as u64);
                earliest = earliest.max(start + offset);
            }

            if flow.rate_pps > 0 || flow.burst.is_some() {
                wait_until(sleep, earliest).await?;
            }

            for seq in first..first + batch {
                buf[4..8].copy_from_slice(&seq.to_be_bytes());
                let (sent, returned) = transfer(buf).await?;
                ensure!(sent == size, "short UDP send");
                buf = returned;
            }

            if let Some(burst) = flow.burst {
                earliest = Instant::now() + Duration::from_micros(burst.gap_us);
            } else if flow.streams > 1 && (first + 1).is_multiple_of(32) {
                // Readiness-based sends can complete synchronously for the entire run.
                future::yield_now().await;
            }
        }

        Ok(Event::Finished(Instant::now()))
    }

    async fn receive(
        &self,
        transfer: &impl AsyncFn(Vec<u8>) -> Result<(usize, Vec<u8>)>,
    ) -> Result<Event> {
        let flow = self.flow;
        let packets = stream_packets(flow, self.index);
        let mut counts = flow.burst.map(|b| BurstCounts::new(b, packets / b.size));
        let mut seen = SequenceSet::new(packets);
        let mut buf = vec![0; flow.payload_bytes + 1];
        let tag = flow.tag.to_be_bytes();
        let mut received = 0;
        self.events.send(Ok(Event::Ready(0))).await?;

        loop {
            let (n, returned) = transfer(buf).await?;
            buf = returned;

            if n < 4 || buf[..4] != tag {
                continue;
            }

            ensure!(n == flow.payload_bytes, "unexpected UDP payload size");
            let seq = u32::from_be_bytes(buf[4..8].try_into()?);

            if !seen.insert(seq)? {
                self.counters.duplicates.fetch_add(1, Ordering::Relaxed);
                continue;
            }

            if counts.as_mut().is_some_and(|c| c.completes_burst(seq)) {
                self.counters.complete.fetch_add(1, Ordering::Relaxed);
            }

            let now = self.epoch.elapsed().as_nanos() as u64;

            if received == 0 {
                self.counters.first_ns.store(now, Ordering::Relaxed);
            }

            received += 1;
            self.counters.last_ns.store(now, Ordering::Relaxed);
            self.counters.received.store(received, Ordering::Release);
        }
    }
}

// Some local executors cannot accept a wake from another thread's timer driver.
async fn sleep(runtime: Runtime, delay: Duration) -> Result<()> {
    if delay.is_zero() {
        return Ok(());
    }

    let deadline = Instant::now() + delay;

    match runtime {
        Runtime::Arctic => arctic_rt::time::Timer::until(deadline)?.await?,
        Runtime::Tokio | Runtime::TokioUring => tokio::time::sleep_until(deadline.into()).await,
        Runtime::Monoio => monoio::time::sleep_until(deadline.into()).await,
        Runtime::Glommio => {
            glommio::timer::Timer::new(delay).await;
        }
        Runtime::Compio => compio::time::sleep_until(deadline).await,
        Runtime::Smol => {
            smol::Timer::at(deadline).await;
        }
    }

    Ok(())
}

async fn wait_until(sleep: &impl AsyncFn(Duration) -> Result<()>, deadline: Instant) -> Result<()> {
    let remaining = deadline.saturating_duration_since(Instant::now());

    if remaining.is_zero() {
        return Ok(());
    }

    // Leave the final fraction of a timer tick to the scheduler, not a blocking spin.
    let margin = Duration::from_millis(1);

    if remaining > margin {
        sleep(remaining - margin).await?;
    }

    while Instant::now() < deadline {
        future::yield_now().await;
    }

    Ok(())
}

// The SSH control thread can take a snapshot even if no receive ever wakes again.
fn snapshot(flow: UdpFlow, counters: &[Arc<Counters>]) -> Value {
    let mut first = u64::MAX;
    let mut last = 0u64;
    let mut duplicates = 0;
    let mut complete = 0;
    let mut counts = Vec::with_capacity(flow.streams);

    for stream in counters {
        let n = stream.received.load(Ordering::Acquire);
        counts.push(n);
        duplicates += stream.duplicates.load(Ordering::Relaxed);
        complete += stream.complete.load(Ordering::Relaxed);

        if n > 0 {
            first = first.min(stream.first_ns.load(Ordering::Relaxed));
            last = last.max(stream.last_ns.load(Ordering::Relaxed));
        }
    }

    let received = counts.iter().sum::<u64>();

    let mut report = json!({
        "received": received, "received_per_stream": counts,
        "lost": u64::from(flow.datagrams) - received, "duplicates": duplicates,
        "receive_s": last.saturating_sub(first) as f64 / 1e9,
    });

    if let Some(burst) = flow.burst {
        report["bursts"] = json!(flow.datagrams / burst.size);
        report["complete_bursts"] = json!(complete);
    }

    report
}

pub async fn run(
    flow: UdpFlow,
    runtime: Runtime,
    spawn: impl AsyncFn(UdpFlow, Stream) -> Result<()>,
) -> Result<()> {
    flow.validate()?;
    let (events, incoming) = channel::unbounded();
    let mut starts = Vec::with_capacity(flow.streams);
    let mut counters = Vec::with_capacity(flow.streams);
    let epoch = Instant::now();

    for index in 0..flow.streams {
        let endpoint = UdpFlow {
            local: client_address(flow.local, index)?,
            peer: client_address(flow.peer, index)?,
            ..flow
        };

        let (signal, start) = channel::bounded(1);
        let stats = Arc::new(Counters::default());

        let stream = Stream {
            runtime,
            flow: endpoint,
            index,
            epoch,
            start,
            counters: Arc::clone(&stats),
            events: events.clone(),
        };

        spawn(endpoint, stream)
            .await
            .with_context(|| format!("binding {}", endpoint.local))?;

        starts.push(signal);
        counters.push(stats);
    }

    drop(events);
    let socket = sockets::bound(libc::IPPROTO_UDP);
    let receiver_socket = socket.clone();

    Builder::new().spawn(move || {
        let _ = io::stdin().read(&mut [0]);

        if flow.is_sender {
            process::exit(1);
        }

        let mut report = snapshot(flow, &counters);
        report["socket"] = receiver_socket;
        let _ = writeln!(io::stdout(), "{report}");
        process::exit(0);
    })?;

    if flow.is_sender {
        for signal in &starts {
            signal.send(epoch).await?;
        }
    }

    let mut warmup_sent = 0;

    for _ in 0..flow.streams {
        let Event::Ready(warmup) = incoming.recv().await?? else {
            anyhow::bail!("UDP stream finished before start");
        };

        warmup_sent += warmup;
    }

    if !flow.is_sender {
        writeln!(io::stdout(), "READY")?;
        io::stdout().flush()?;
        incoming.recv().await??;
        anyhow::bail!("UDP receiver exited unexpectedly");
    }

    let sent: Vec<_> = (0..flow.streams).map(|i| stream_packets(flow, i)).collect();
    let start = Instant::now();

    for signal in starts {
        signal.send(start).await?;
    }

    let mut end = start;

    for _ in 0..flow.streams {
        let Event::Finished(finished) = incoming.recv().await?? else {
            anyhow::bail!("duplicate UDP readiness signal");
        };

        end = end.max(finished);
    }

    let report = json!({
        "warmup_sent": warmup_sent, "sent": flow.datagrams, "sent_per_stream": sent,
        "send_s": (end - start).as_secs_f64(), "socket": socket,
    });

    writeln!(io::stdout(), "{report}")?;
    Ok(())
}

////////////////////////////////////////////////////////////////////////////////

#[cfg(test)]
mod tests {
    use std::time::{Duration, Instant};

    use anyhow::Result;
    use test_case::test_case;

    use crate::{Burst, Runtime, UdpFlow};

    use super::{BurstCounts, SequenceSet, stream_packets, warm_up};

    #[test_case(None, [11, 11, 10]; "individual datagrams")]
    #[test_case(Some(Burst { size: 8, gap_us: 100 }), [16, 8, 8]; "whole bursts")]
    fn distributes_remainder(burst: Option<Burst>, expected: [u32; 3]) -> Result<()> {
        let flow = UdpFlow {
            warmup_ms: 0,
            streams: 3,
            datagrams: 32,
            rate_pps: 0,
            payload_bytes: 64,
            tag: 1,
            is_sender: true,
            local: "127.0.0.1:9000".parse()?,
            peer: "127.0.0.2:9000".parse()?,
            burst,
        };

        flow.validate()?;
        let counts = [0, 1, 2].map(|index| stream_packets(flow, index));
        assert_eq!(counts, expected);
        Ok(())
    }

    #[test]
    fn disabled_warmup_does_not_transfer() -> Result<()> {
        let transfer = async |_: Vec<u8>| Err(anyhow::anyhow!("unexpected warmup send"));

        let result = smol::block_on(warm_up(
            &async |delay| super::sleep(Runtime::Smol, delay).await,
            1,
            vec![0; 8],
            1,
            Duration::ZERO,
            None,
            &transfer,
        ))?;

        assert_eq!(result, (0, vec![0; 8]));
        Ok(())
    }

    #[test]
    fn warmup_uses_a_distinct_tag_and_leaves_a_burst_gap() -> Result<()> {
        let burst = Burst {
            size: 2,
            gap_us: 20_000,
        };

        let duration = Duration::from_millis(5);

        let transfer = async |buf: Vec<u8>| {
            assert_ne!(buf[..4], 42u32.to_be_bytes());
            Ok((buf.len(), buf))
        };

        let start = Instant::now();

        let future = warm_up(
            &async |delay| super::sleep(Runtime::Smol, delay).await,
            1,
            vec![0; 8],
            42,
            duration,
            Some(burst),
            &transfer,
        );

        let (sent, _) = smol::block_on(future)?;
        assert!((1..=2).contains(&sent));
        assert!(start.elapsed() >= Duration::from_micros(burst.gap_us));
        Ok(())
    }

    #[test]
    fn burst_completion_ignores_duplicates_and_reordering() -> Result<()> {
        let mut seen = SequenceSet::new(6);

        let burst = Burst {
            size: 2,
            gap_us: 100,
        };

        let mut counts = BurstCounts::new(burst, 3);
        let mut completed = Vec::new();

        for seq in [3, 0, 3, 2, 5, 0, 1] {
            if seen.insert(seq)? && counts.completes_burst(seq) {
                completed.push(seq);
            }
        }

        assert_eq!(completed, [2, 1]);
        Ok(())
    }

    #[test]
    fn reordered_packets_fill_gaps_only_once() -> Result<()> {
        let mut seen = SequenceSet::new(65);
        assert!(seen.insert(64)?);
        assert!(seen.insert(0)?);
        assert!(!seen.insert(64)?);
        assert!(seen.insert(63)?);
        assert!(!seen.insert(0)?);
        assert!(seen.insert(65).is_err());
        Ok(())
    }
}
