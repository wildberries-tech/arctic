use std::net::SocketAddr;
use std::time::{Duration, Instant};

use anyhow::{Context, Result, ensure};
use serde_json::{Value, json};

use crate::proto::{Burst, UdpFlow};

pub fn validate_clients(clients: usize) -> Result<()> {
    ensure!(
        (1..=usize::from(u16::MAX)).contains(&clients),
        "invalid UDP client count"
    );

    Ok(())
}

pub fn client_address(mut address: SocketAddr, index: usize) -> Result<SocketAddr> {
    let port = address
        .port()
        .checked_add(u16::try_from(index)?)
        .context("UDP port range overflow")?;

    address.set_port(port);
    Ok(address)
}

fn burst_count(burst: Burst, datagrams: u32) -> Result<u32> {
    ensure!(burst.size > 0, "burst_size must be positive");

    ensure!(
        datagrams.is_multiple_of(burst.size),
        "datagrams must be a multiple of burst_size"
    );

    Ok(datagrams / burst.size)
}

pub fn validate(flow: UdpFlow) -> Result<()> {
    ensure!(flow.streams > 0, "streams must be positive");

    ensure!(
        (8..=65507).contains(&flow.payload_bytes),
        "invalid UDP payload size"
    );

    let batches = match flow.burst {
        Some(burst) => burst_count(burst, flow.datagrams)?,
        None => flow.datagrams,
    };

    ensure!(
        batches as usize >= flow.streams,
        "need at least one datagram or complete burst per stream"
    );

    client_address(flow.local, flow.streams - 1)?;
    client_address(flow.peer, flow.streams - 1)?;
    Ok(())
}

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

// Each socket owns its sequence space. Split whole bursts, not individual burst packets.
pub fn stream_packets(flow: UdpFlow, index: usize) -> u32 {
    let batch = flow.burst.map_or(1, |b| b.size);
    let batches = flow.datagrams / batch;
    let streams = flow.streams as u32;
    (batches / streams + u32::from((index as u32) < batches % streams)) * batch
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

async fn wait_until(
    sleep: &impl AsyncFn(Duration) -> Result<()>,
    deadline: Instant,
    yield_now: &impl AsyncFn(),
) -> Result<()> {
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
        yield_now().await;
    }

    Ok(())
}

/// Run warm-up first. The caller releases every stream at the same measurement timestamp.
pub async fn send(
    flow: UdpFlow,
    index: usize,
    transfer: impl AsyncFn(Vec<u8>) -> Result<(usize, Vec<u8>)>,
    sleep: impl AsyncFn(Duration) -> Result<()>,
    yield_now: impl AsyncFn(),
    ready: impl AsyncFnOnce(u64) -> Result<Instant>,
) -> Result<(u64, Instant)> {
    let size = flow.payload_bytes;
    let duration = Duration::from_millis(flow.warmup_ms);
    let buf = vec![0x5a; size];

    let (warmup, mut buf) = warm_up(
        &sleep,
        flow.streams,
        buf,
        flow.tag,
        duration,
        flow.burst,
        &transfer,
    )
    .await?;

    buf[..4].copy_from_slice(&flow.tag.to_be_bytes());
    let batch = flow.burst.map_or(1, |b| b.size);
    let packets = stream_packets(flow, index);
    let start = ready(warmup).await?;
    let mut earliest = start;

    for first in (0..packets).step_by(batch as usize) {
        // Interleave the streams on one absolute schedule. A slow send does not shift
        // all later deadlines. Burst pacing delays only the start of a whole batch.
        if flow.rate_pps > 0 {
            // Earn the whole batch before sending it, including the first one.
            let due =
                u64::from(first) * flow.streams as u64 + (index as u64 + 1) * u64::from(batch);

            let offset = Duration::from_nanos(due * 1_000_000_000 / flow.rate_pps as u64);
            earliest = earliest.max(start + offset);
        }

        if flow.rate_pps > 0 || flow.burst.is_some() {
            wait_until(&sleep, earliest, &yield_now).await?;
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
            yield_now().await;
        }
    }

    Ok((warmup, Instant::now()))
}

#[derive(Debug, Default)]
pub struct Counters {
    received: u32,
    duplicates: u64,
    complete: u32,
    first: Option<Instant>,
    last: Option<Instant>,
}

#[derive(Debug)]
pub struct Receiver {
    tag: [u8; 4],
    size: usize,
    seen: SequenceSet,
    bursts: Option<BurstCounts>,
    pub counters: Counters,
}

impl Receiver {
    pub fn new(flow: UdpFlow, index: usize) -> Self {
        let packets = stream_packets(flow, index);

        Self {
            tag: flow.tag.to_be_bytes(),
            size: flow.payload_bytes,
            seen: SequenceSet::new(packets),
            bursts: flow.burst.map(|b| BurstCounts::new(b, packets / b.size)),
            counters: Counters::default(),
        }
    }

    pub fn record(&mut self, buf: &[u8]) -> Result<()> {
        let n = buf.len();

        if n < 4 || buf[..4] != self.tag {
            return Ok(());
        }

        ensure!(n == self.size, "unexpected UDP payload size");
        let seq = u32::from_be_bytes(buf[4..8].try_into()?);

        if !self.seen.insert(seq)? {
            self.counters.duplicates += 1;
            return Ok(());
        }

        if self.bursts.as_mut().is_some_and(|c| c.completes_burst(seq)) {
            self.counters.complete += 1;
        }

        let now = Instant::now();
        self.counters.first.get_or_insert(now);
        self.counters.last = Some(now);
        self.counters.received += 1;
        Ok(())
    }
}

pub fn snapshot(flow: UdpFlow, counters: &[Counters]) -> Value {
    let first = counters.iter().filter_map(|s| s.first).min();
    let last = counters.iter().filter_map(|s| s.last).max();

    let elapsed = first
        .zip(last)
        .map_or(Duration::ZERO, |(first, last)| last - first);

    let duplicates = counters.iter().map(|s| s.duplicates).sum::<u64>();
    let counts: Vec<_> = counters.iter().map(|s| s.received).collect();
    let received = counts.iter().sum::<u32>();

    let mut metrics = json!({
        "received": received,
        "received_per_stream": counts,
        "lost": flow.datagrams - received,
        "duplicates": duplicates,
        "receive_s": elapsed.as_secs_f64(),
    });

    if let Some(burst) = flow.burst {
        let complete = counters.iter().map(|s| s.complete).sum::<u32>();
        metrics["bursts"] = json!(flow.datagrams / burst.size);
        metrics["complete_bursts"] = json!(complete);
    }

    metrics
}

////////////////////////////////////////////////////////////////////////////////

#[cfg(test)]
mod tests {
    use anyhow::Result;
    use test_case::test_case;

    use crate::proto::{Burst, UdpFlow};

    use super::{BurstCounts, SequenceSet, stream_packets, validate};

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

        validate(flow)?;
        let counts = [0, 1, 2].map(|index| stream_packets(flow, index));
        assert_eq!(counts, expected);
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
