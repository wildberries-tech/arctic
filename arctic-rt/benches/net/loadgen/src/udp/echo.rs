use std::net::{Ipv4Addr, Ipv6Addr, SocketAddr};
use std::time::{Duration, Instant};

use anyhow::{Result, anyhow, ensure};
use common::proto::{UdpLoad, WorkerReport};
use common::sockets;
use common::udp::validate_clients;
use serde_json::{Value, json};
use tokio::net::UdpSocket;
use tokio::task::JoinSet;
use tokio::time::timeout_at;

use crate::gate::{Gate, Participant};
use crate::{TIMEOUT, report, timed};

use super::client_address;

const UDP_WARMUP: u8 = 0x80;

#[derive(Debug, Default)]
struct Sample {
    warmup_sent: u64,
    replies: u64,
    stale: u64,
    total: Duration,
    max: Duration,
}

async fn exchange(
    socket: &UdpSocket,
    request: &mut [u8],
    reply: &mut [u8],
    seq: u32,
    timeout: Duration,
    stale: &mut u64,
) -> Result<Option<Duration>> {
    request[4..8].copy_from_slice(&seq.to_be_bytes());
    let start = Instant::now();

    let deadline = start
        .checked_add(timeout)
        .ok_or_else(|| anyhow!("invalid UDP timeout"))?;

    let sent = timed(socket.send(request)).await?;
    ensure!(sent == request.len(), "short UDP send");

    while Instant::now() < deadline {
        let Ok(received) = timeout_at(deadline.into(), socket.recv(reply)).await else {
            break;
        };

        let n = received?;
        let now = Instant::now();

        // A ready socket can win the race with an expired Tokio timer.
        if now > deadline {
            break;
        }

        ensure!(n == request.len(), "invalid UDP reply size");
        let is_late_warmup = reply[0] & UDP_WARMUP != 0 && request[0] & UDP_WARMUP == 0;

        if is_late_warmup {
            reply[0] &= !UDP_WARMUP;
        }

        ensure!(reply[..4] == request[..4], "invalid UDP client id");

        if is_late_warmup {
            continue;
        }

        if reply[4..8] < request[4..8] {
            *stale += 1;
            continue;
        }

        ensure!(
            reply[..n] == request[..],
            "invalid UDP echo for request {seq}"
        );

        return Ok(Some(now - start));
    }

    Ok(None)
}

async fn client(
    load: UdpLoad,
    id: usize,
    socket: UdpSocket,
    warm_ready: Option<Participant>,
    ready: Participant,
) -> Result<(Sample, Instant)> {
    let timeout = Duration::from_millis(load.timeout_ms);
    let mut request = vec![id as u8; load.payload_bytes];
    request[..4].copy_from_slice(&(id as u32).to_be_bytes());

    // One extra byte detects an oversized reply even if recv truncates it.
    let mut reply = vec![0; load.payload_bytes + 1];
    let mut sample = Sample::default();

    if let Some(warm_ready) = warm_ready {
        let warmup = Duration::from_millis(load.warmup_ms);
        request[0] |= UDP_WARMUP;
        warm_ready.wait().await?;
        let start = Instant::now();
        let mut stale = 0;

        loop {
            let remaining = warmup.saturating_sub(start.elapsed());

            if remaining.is_zero() && sample.warmup_sent != 0 {
                break;
            }

            let seq = sample.warmup_sent as u32;
            let limit = timeout.min(remaining);
            exchange(&socket, &mut request, &mut reply, seq, limit, &mut stale).await?;
            sample.warmup_sent += 1;
        }

        request[0] &= !UDP_WARMUP;
    }

    ready.wait().await?;
    let mut last_reply = Instant::now();

    for seq in 0..load.requests_per_client {
        let rtt = exchange(
            &socket,
            &mut request,
            &mut reply,
            seq,
            timeout,
            &mut sample.stale,
        )
        .await?;

        if let Some(rtt) = rtt {
            sample.replies += 1;
            sample.total += rtt;
            sample.max = sample.max.max(rtt);
            last_reply = Instant::now();
        }

        ensure!(
            last_reply.elapsed() < TIMEOUT.max(timeout),
            "UDP client {id} stopped receiving replies"
        );
    }

    Ok((sample, Instant::now()))
}

pub(super) async fn run(load: UdpLoad) -> Result<WorkerReport> {
    ensure!(
        (8..=65507).contains(&load.payload_bytes),
        "invalid UDP payload size"
    );

    validate_clients(load.clients)?;

    ensure!(load.requests_per_client > 0, "empty UDP workload");
    ensure!(load.timeout_ms > 0, "invalid UDP timeout");

    let mut settings = Value::Null;
    let mut tasks = JoinSet::new();
    let warm_gate = (load.warmup_ms != 0).then(Gate::new);
    let gate = Gate::new();

    for id in 0..load.clients {
        let local = if let Some(local) = load.local {
            client_address(local, id)?
        } else if load.address.is_ipv4() {
            SocketAddr::from((Ipv4Addr::UNSPECIFIED, 0))
        } else {
            SocketAddr::from((Ipv6Addr::UNSPECIFIED, 0))
        };

        let peer = if load.local.is_some() {
            client_address(load.address, id)?
        } else {
            load.address
        };

        let socket = timed(UdpSocket::bind(local)).await?;
        timed(socket.connect(peer)).await?;

        if id == 0 {
            settings = sockets::sample(&socket);
        }

        let warm_ready = warm_gate.as_ref().map(Gate::participant);
        let ready = gate.participant();
        tasks.spawn(client(load, id, socket, warm_ready, ready));
    }

    if let Some(warm_gate) = warm_gate {
        warm_gate.start(&mut tasks).await?;
    }

    let before = gate.start(&mut tasks).await?;
    let mut end = before;
    let mut total = Sample::default();

    while let Some(result) = tasks.join_next().await {
        let (sample, finished) = result??;
        total.warmup_sent += sample.warmup_sent;
        total.replies += sample.replies;
        total.stale += sample.stale;
        total.total += sample.total;
        total.max = total.max.max(sample.max);
        end = end.max(finished);
    }

    ensure!(total.replies > 0, "no valid UDP replies");
    let sent = load.clients as u64 * u64::from(load.requests_per_client);
    let lost = sent - total.replies;
    let seconds = (end - before).as_secs_f64();
    let rate = total.replies as f64 / seconds;

    Ok(report(json!({
        "socket": settings,
        "warmup_sent": total.warmup_sent,
        "sent": sent,
        "replies": total.replies,
        "lost": lost,
        "stale": total.stale,
        "elapsed_s": seconds,
        "replies_per_s": rate,
        "payload_bytes_per_s_each_way": rate * load.payload_bytes as f64,
        "loss_percent": lost as f64 * 100. / sent as f64,
        "mean_rtt_us": total.total.as_secs_f64() * 1e6 / total.replies as f64,
        "max_rtt_us": total.max.as_secs_f64() * 1e6,
    })))
}

////////////////////////////////////////////////////////////////////////////////

#[cfg(test)]
mod tests {
    use std::time::Duration;

    use anyhow::Result;
    use common::proto::{UdpLoad, WorkerReport};
    use tokio::net::UdpSocket;
    use tokio::time::timeout;

    use super::run;

    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn late_warmup_is_not_a_reply_or_stale() -> Result<()> {
        let socket = UdpSocket::bind("127.0.0.1:0").await?;

        let load = UdpLoad {
            address: socket.local_addr()?,
            local: None,
            clients: 1,
            requests_per_client: 1,
            timeout_ms: 500,
            warmup_ms: 10,
            payload_bytes: 8,
        };

        let peer = async {
            let mut warmup = [0; 8];
            let mut measured = [0; 8];
            let (_, addr) = socket.recv_from(&mut warmup).await?;
            let (_, next) = socket.recv_from(&mut measured).await?;
            assert_eq!(addr, next);
            assert_eq!(warmup[0], 0x80);
            assert_eq!(measured[0], 0);
            socket.send_to(&warmup, addr).await?;
            socket.send_to(&measured, addr).await?;
            Ok(())
        };

        let test = async { tokio::try_join!(run(load), peer) };
        let (WorkerReport(result), ()) = timeout(Duration::from_secs(2), test).await??;
        assert_eq!(result["warmup_sent"], 1);
        assert_eq!(result["sent"], 1);
        assert_eq!(result["replies"], 1);
        assert_eq!(result["stale"], 0);
        assert_eq!(result["lost"], 0);
        Ok(())
    }

    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn late_echo_does_not_satisfy_the_next_request() -> Result<()> {
        let socket = UdpSocket::bind("127.0.0.1:0").await?;

        let load = UdpLoad {
            address: socket.local_addr()?,
            local: None,
            clients: 1,
            requests_per_client: 2,
            timeout_ms: 100,
            warmup_ms: 0,
            payload_bytes: 8,
        };

        let peer = async {
            let mut first = [0; 8];
            let mut second = [0; 8];
            let (_, addr) = socket.recv_from(&mut first).await?;
            socket.recv_from(&mut second).await?;
            socket.send_to(&first, addr).await?;
            socket.send_to(&second, addr).await?;
            Ok(())
        };

        let test = async { tokio::try_join!(run(load), peer) };
        let (WorkerReport(result), ()) = timeout(Duration::from_secs(2), test).await??;
        assert_eq!(result["warmup_sent"], 0);
        assert_eq!(result["lost"], 1);
        assert_eq!(result["replies"], 1);
        assert_eq!(result["stale"], 1);
        assert_eq!(result["loss_percent"], 50.);
        Ok(())
    }
}
