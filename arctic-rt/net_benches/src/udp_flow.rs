use std::io::{self, Read, Write};
use std::process;
use std::sync::atomic::{AtomicU64, Ordering};
use std::thread::{self, Builder};
use std::time::{Duration, Instant};

use anyhow::{Result, ensure};
use serde_json::json;

use crate::{Burst, UdpFlow, sockets};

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

// One flow per process. The control thread can finish even if recv never wakes again.
static RECEIVED: AtomicU64 = AtomicU64::new(0);
static DUPLICATES: AtomicU64 = AtomicU64::new(0);
static SPAN_NS: AtomicU64 = AtomicU64::new(0);
static COMPLETE_BURSTS: AtomicU64 = AtomicU64::new(0);

pub async fn run(
    flow: UdpFlow,
    transfer: impl AsyncFn(Vec<u8>) -> Result<(usize, Vec<u8>)>,
) -> Result<()> {
    let size = flow.payload_bytes;
    ensure!((8..=65507).contains(&size), "invalid UDP payload size");

    ensure!(
        (1..=100_000_000).contains(&flow.datagrams),
        "invalid datagram count"
    );

    let bursts = flow.burst.map(|b| b.count(flow.datagrams)).transpose()?;

    let socket = sockets::bound(libc::IPPROTO_UDP);
    let receiver_socket = socket.clone();

    Builder::new().spawn(move || {
        let _ = io::stdin().read(&mut [0]);

        if flow.is_sender {
            process::exit(1);
        }

        let received = RECEIVED.load(Ordering::Acquire);

        let mut report = json!({
            "socket": receiver_socket,
            "received": received,
            "lost": u64::from(flow.datagrams) - received,
            "duplicates": DUPLICATES.load(Ordering::Relaxed),
            "receive_s": SPAN_NS.load(Ordering::Relaxed) as f64 / 1e9,
        });

        if let Some(count) = bursts {
            report["bursts"] = json!(count);
            report["complete_bursts"] = json!(COMPLETE_BURSTS.load(Ordering::Relaxed));
        }

        let _ = writeln!(io::stdout(), "{report}");
        process::exit(0);
    })?;

    let tag = flow.tag.to_be_bytes();

    if flow.is_sender {
        let mut buf = vec![0x5a; size];
        buf[..4].copy_from_slice(&tag);
        let batch = flow.burst.map_or(flow.datagrams, |b| b.size);
        let gap = flow.burst.map(|b| Duration::from_micros(b.gap_us));
        let start = Instant::now();

        for first in (0..flow.datagrams).step_by(batch as usize) {
            if let Some(pause) = gap.filter(|_| first != 0) {
                thread::sleep(pause);
            }

            for seq in first..first + batch {
                buf[4..8].copy_from_slice(&seq.to_be_bytes());
                let (sent, returned) = transfer(buf).await?;
                ensure!(sent == size, "short UDP send");
                buf = returned;
            }
        }

        let seconds = start.elapsed().as_secs_f64();
        let report = json!({"sent": flow.datagrams, "send_s": seconds, "socket": socket});
        writeln!(io::stdout(), "{report}")?;
        return Ok(());
    }

    let mut counts = flow
        .burst
        .zip(bursts)
        .map(|(burst, count)| BurstCounts::new(burst, count));

    let mut seen = SequenceSet::new(flow.datagrams);
    let mut buf = vec![0; size + 1];
    let mut first = None;
    let mut received = 0;
    writeln!(io::stdout(), "READY")?;
    io::stdout().flush()?;

    loop {
        let (n, returned) = transfer(buf).await?;
        buf = returned;

        // Ignore delayed traffic from a previous runtime on the same port.
        if n < 4 || buf[..4] != tag {
            continue;
        }

        ensure!(n == size, "unexpected UDP payload size");
        let seq = u32::from_be_bytes(buf[4..8].try_into()?);

        if !seen.insert(seq)? {
            DUPLICATES.fetch_add(1, Ordering::Relaxed);
            continue;
        }

        if counts.as_mut().is_some_and(|c| c.completes_burst(seq)) {
            COMPLETE_BURSTS.fetch_add(1, Ordering::Relaxed);
        }

        let now = Instant::now();
        let span = now.duration_since(*first.get_or_insert(now));
        received += 1;
        SPAN_NS.store(span.as_nanos() as u64, Ordering::Relaxed);
        RECEIVED.store(received, Ordering::Release);
    }
}

////////////////////////////////////////////////////////////////////////////////

#[cfg(test)]
mod tests {
    use anyhow::Result;

    use crate::Burst;

    use super::{BurstCounts, SequenceSet};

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
