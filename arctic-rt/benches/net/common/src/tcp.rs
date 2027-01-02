use anyhow::{Context, Result, ensure};

use crate::proto::{HalfClose, ProxyProfile, Traffic};

pub const PROXY_HALF_CLOSE: HalfClose = HalfClose {
    request_bytes: 4096,
    response_bytes: 65536,
};

pub fn validate_connections(connections: usize) -> Result<()> {
    // Each connection to the same endpoint needs a distinct nonzero source port.
    let max = usize::from(u16::MAX);

    ensure!(
        (1..=max).contains(&connections),
        "connections must be 1..={max}"
    );

    Ok(())
}

impl Traffic {
    pub fn validate(self) -> Result<()> {
        ensure!(self.chunks > 0, "empty proxy workload");

        let is_slow = matches!(
            self.profile,
            ProxyProfile::SlowClient | ProxyProfile::SlowUpstream
        );

        if is_slow {
            ensure!(self.slow_read_us > 0, "slow_read_us must be positive");
        }

        Ok(())
    }
}

pub fn validate_uring_size(size: usize) -> Result<()> {
    ensure!(
        size > 0 && u32::try_from(size).is_ok(),
        "invalid io_uring buffer size {size}"
    );

    Ok(())
}

pub fn validate_send(connections: usize, bytes: usize, payload: usize) -> Result<usize> {
    validate_connections(connections)?;
    validate_uring_size(payload)?;
    ensure!(bytes > 0, "empty send workload");

    ensure!(
        bytes.is_multiple_of(payload),
        "bytes_per_connection must be a multiple of payload_bytes"
    );

    bytes
        .checked_mul(connections)
        .context("byte count overflow")
}

pub fn payload_bytes(profile: ProxyProfile) -> usize {
    match profile {
        ProxyProfile::SmallPackets => 64,
        ProxyProfile::LargePackets => 64 * 1024,
        ProxyProfile::HalfClose => PROXY_HALF_CLOSE.request_bytes,
        _ => 16 * 1024,
    }
}

pub fn is_streaming(profile: ProxyProfile) -> bool {
    matches!(
        profile,
        ProxyProfile::FullDuplex | ProxyProfile::SlowClient | ProxyProfile::SlowUpstream
    )
}

// A request consists of one repeated byte. Its complement identifies the response.
#[derive(Debug)]
pub struct PendingRequest {
    remaining: usize,
    tag: Option<u8>,
}

impl PendingRequest {
    pub fn new(spec: HalfClose) -> Self {
        Self {
            remaining: spec.request_bytes,
            tag: None,
        }
    }

    pub fn consume(&mut self, bytes: &[u8]) -> Result<()> {
        ensure!(bytes.len() <= self.remaining, "trailing request data");
        let first = bytes.first().context("empty request chunk")?;
        let tag = *self.tag.get_or_insert(*first);

        ensure!(
            bytes.iter().all(|&byte| byte == tag),
            "invalid request data"
        );

        self.remaining -= bytes.len();
        Ok(())
    }

    pub fn finish(self) -> Result<u8> {
        ensure!(self.remaining == 0, "truncated half-close request");
        Ok(!self.tag.context("empty half-close request")?)
    }
}
