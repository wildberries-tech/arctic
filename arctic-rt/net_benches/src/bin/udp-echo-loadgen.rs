use std::io::ErrorKind;
use std::net::{Ipv4Addr, Ipv6Addr, UdpSocket};
use std::sync::mpsc;
use std::thread::{self, Builder};
use std::time::{Duration, Instant};

use anyhow::{Result, anyhow, ensure};
use net_benches::traffic::{TIMEOUT, UDP_WARMUP, run_loadgen, wait_for_start};
use net_benches::{UdpLoad, client_address, sockets};
use serde_json::{Value, json};

#[derive(Debug, Default)]
struct Sample {
    warmup_sent: u64,
    replies: u64,
    stale: u64,
    total: Duration,
    max: Duration,
}

fn main() -> Result<()> {
    run_loadgen(run)
}

fn exchange(
    socket: &UdpSocket,
    request: &mut [u8],
    reply: &mut [u8],
    seq: u32,
    timeout: Duration,
    stale: &mut u64,
) -> Result<Option<Duration>> {
    request[4..8].copy_from_slice(&seq.to_be_bytes());
    let start = Instant::now();
    ensure!(socket.send(request)? == request.len(), "short UDP send");
    let mut has_stale = false;
    let mut received = None;

    loop {
        let n = match socket.recv(reply) {
            Ok(n) => n,
            Err(e) => match e.kind() {
                ErrorKind::WouldBlock | ErrorKind::TimedOut => break,
                _ => return Err(e.into()),
            },
        };

        let rtt = start.elapsed();
        ensure!(n == request.len(), "invalid UDP reply size");
        let is_late_warmup = reply[0] & UDP_WARMUP != 0 && request[0] & UDP_WARMUP == 0;

        ensure!(
            is_late_warmup || reply[..4] == request[..4],
            "invalid UDP client id"
        );

        if is_late_warmup || reply[4..8] < request[4..8] {
            if !is_late_warmup {
                *stale += 1;
            }

            let remaining = timeout.saturating_sub(rtt);

            if remaining.is_zero() {
                break;
            }

            socket.set_read_timeout(Some(remaining))?;
            has_stale = true;
            continue;
        }

        ensure!(
            reply[..n] == request[..],
            "invalid UDP echo for request {seq}"
        );

        if rtt <= timeout {
            received = Some(rtt);
        }

        break;
    }

    if has_stale {
        socket.set_read_timeout(Some(timeout))?;
    }

    Ok(received)
}

fn run(load: UdpLoad) -> Result<Value> {
    ensure!(
        (8..=65507).contains(&load.payload_bytes),
        "invalid UDP payload size"
    );

    ensure!(load.clients <= 1 << 31, "UDP client id overlaps warmup bit");
    let warmup = Duration::from_millis(load.warmup_ms);
    let timeout = Duration::from_millis(load.timeout_ms);
    let mut total = Sample::default();
    let mut settings = Value::Null;

    let elapsed = thread::scope(|scope| -> Result<Duration> {
        let (warm_ready, warm_waiting) = mpsc::channel();
        let (ready, waiting) = mpsc::channel();
        let mut workers = Vec::with_capacity(load.clients);

        for id in 0..load.clients {
            let socket = if let Some(local) = load.local {
                UdpSocket::bind(client_address(local, id)?)?
            } else if load.address.is_ipv4() {
                UdpSocket::bind((Ipv4Addr::UNSPECIFIED, 0))?
            } else {
                UdpSocket::bind((Ipv6Addr::UNSPECIFIED, 0))?
            };

            let peer = if load.local.is_some() {
                client_address(load.address, id)?
            } else {
                load.address
            };

            socket.connect(peer)?;
            socket.set_read_timeout(Some(timeout))?;
            socket.set_write_timeout(Some(TIMEOUT))?;

            if id == 0 {
                settings = sockets::client(&socket, libc::IPPROTO_UDP);
            }

            let ready = ready.clone();
            let warm_ready = (!warmup.is_zero()).then(|| warm_ready.clone());

            let worker = Builder::new().spawn_scoped(scope, move || -> Result<_> {
                let mut request = vec![id as u8; load.payload_bytes];
                request[..4].copy_from_slice(&(id as u32).to_be_bytes());

                // One extra byte detects an oversized reply even if recv truncates it.
                let mut reply = vec![0; load.payload_bytes + 1];
                let mut sample = Sample::default();

                if let Some(warm_ready) = warm_ready {
                    wait_for_start(warm_ready)?;
                    request[0] |= UDP_WARMUP;
                    let start = Instant::now();
                    let mut stale = 0;

                    loop {
                        let remaining = warmup.saturating_sub(start.elapsed());

                        if remaining.is_zero() && sample.warmup_sent != 0 {
                            break;
                        }

                        let limit = timeout.min(remaining.max(Duration::from_micros(1)));

                        if limit < timeout {
                            socket.set_read_timeout(Some(limit))?;
                        }

                        let seq = sample.warmup_sent as u32;
                        exchange(&socket, &mut request, &mut reply, seq, limit, &mut stale)?;
                        sample.warmup_sent += 1;
                    }

                    request[0] &= !UDP_WARMUP;
                    socket.set_read_timeout(Some(timeout))?;
                }

                wait_for_start(ready)?;
                let mut last_reply = Instant::now();

                for seq in 0..load.requests_per_client {
                    let rtt = exchange(
                        &socket,
                        &mut request,
                        &mut reply,
                        seq,
                        timeout,
                        &mut sample.stale,
                    )?;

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
            })?;

            workers.push(worker);
        }

        drop(warm_ready);
        drop(ready);
        let warm_starts: Vec<_> = warm_waiting.into_iter().collect();

        for start in warm_starts {
            start.send(())?;
        }

        let starts: Vec<_> = waiting.into_iter().collect();
        let before = Instant::now();

        for start in starts {
            start.send(())?;
        }

        let mut end = before;

        for worker in workers {
            let (sample, finished) = worker
                .join()
                .map_err(|_| anyhow!("UDP client panicked"))??;

            total.warmup_sent += sample.warmup_sent;
            total.replies += sample.replies;
            total.stale += sample.stale;
            total.total += sample.total;
            total.max = total.max.max(sample.max);
            end = end.max(finished);
        }

        Ok(end - before)
    })?;

    let sent = load.clients as u64 * u64::from(load.requests_per_client);
    let lost = sent - total.replies;
    let seconds = elapsed.as_secs_f64();
    let rate = total.replies as f64 / seconds;
    ensure!(total.replies > 0, "no valid UDP replies");

    Ok(json!({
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
    }))
}

////////////////////////////////////////////////////////////////////////////////

#[cfg(test)]
mod tests {
    use std::net::UdpSocket;
    use std::thread;
    use std::time::Duration;

    use anyhow::{Result, anyhow};
    use net_benches::UdpLoad;

    use super::run;

    #[test]
    fn late_warmup_is_not_a_reply_or_stale() -> Result<()> {
        let socket = UdpSocket::bind("127.0.0.1:0")?;
        socket.set_read_timeout(Some(Duration::from_secs(2)))?;

        let load = UdpLoad {
            address: socket.local_addr()?,
            local: None,
            clients: 1,
            requests_per_client: 1,
            timeout_ms: 500,
            warmup_ms: 10,
            payload_bytes: 8,
        };

        let peer = thread::spawn(move || -> Result<()> {
            let mut warmup = [0; 8];
            let mut measured = [0; 8];
            let (_, addr) = socket.recv_from(&mut warmup)?;
            let (_, next) = socket.recv_from(&mut measured)?;
            assert_eq!(addr, next);
            assert_eq!(warmup[0], 0x80);
            assert_eq!(measured[0], 0);
            socket.send_to(&warmup, addr)?;
            socket.send_to(&measured, addr)?;
            Ok(())
        });

        let result = run(load)?;
        peer.join().map_err(|_| anyhow!("UDP peer panicked"))??;
        assert_eq!(result["warmup_sent"], 1);
        assert_eq!(result["sent"], 1);
        assert_eq!(result["replies"], 1);
        assert_eq!(result["stale"], 0);
        assert_eq!(result["lost"], 0);
        Ok(())
    }

    #[test]
    fn late_echo_does_not_satisfy_the_next_request() -> Result<()> {
        let socket = UdpSocket::bind("127.0.0.1:0")?;
        socket.set_read_timeout(Some(Duration::from_secs(2)))?;

        let load = UdpLoad {
            address: socket.local_addr()?,
            local: None,
            clients: 1,
            requests_per_client: 2,
            timeout_ms: 100,
            warmup_ms: 0,
            payload_bytes: 8,
        };

        let peer = thread::spawn(move || -> Result<()> {
            let mut first = [0; 8];
            let mut second = [0; 8];
            let (_, addr) = socket.recv_from(&mut first)?;
            socket.recv_from(&mut second)?;
            socket.send_to(&first, addr)?;
            socket.send_to(&second, addr)?;
            Ok(())
        });

        let result = run(load)?;
        peer.join().map_err(|_| anyhow!("UDP peer panicked"))??;
        assert_eq!(result["warmup_sent"], 0);
        assert_eq!(result["lost"], 1);
        assert_eq!(result["replies"], 1);
        assert_eq!(result["stale"], 1);
        assert_eq!(result["loss_percent"], 50.);
        Ok(())
    }
}
