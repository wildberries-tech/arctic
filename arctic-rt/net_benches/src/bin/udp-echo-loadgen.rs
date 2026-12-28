use std::io::ErrorKind;
use std::net::{Ipv4Addr, Ipv6Addr, UdpSocket};
use std::sync::mpsc;
use std::thread::{self, Builder};
use std::time::{Duration, Instant};

use anyhow::{Result, anyhow, ensure};
use net_benches::traffic::{TIMEOUT, run_loadgen, wait_for_start};
use net_benches::{UdpLoad, client_address, sockets};
use serde_json::{Value, json};

#[derive(Debug, Default)]
struct Sample {
    replies: u64,
    stale: u64,
    total: Duration,
    max: Duration,
}

fn main() -> Result<()> {
    run_loadgen(run)
}

fn run(load: UdpLoad) -> Result<Value> {
    ensure!(
        (8..=65507).contains(&load.payload_bytes),
        "invalid UDP payload size"
    );

    let timeout = Duration::from_millis(load.timeout_ms);
    let (ready, waiting) = mpsc::channel();
    let mut total = Sample::default();
    let mut settings = Value::Null;

    let elapsed = thread::scope(|scope| -> Result<Duration> {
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

            let worker = Builder::new().spawn_scoped(scope, move || -> Result<_> {
                let mut request = vec![id as u8; load.payload_bytes];
                request[..4].copy_from_slice(&(id as u32).to_be_bytes());

                // One extra byte detects an oversized reply even if recv truncates it.
                let mut reply = vec![0; load.payload_bytes + 1];
                let mut sample = Sample::default();
                wait_for_start(ready)?;
                let mut last_reply = Instant::now();

                for seq in 0..load.requests_per_client {
                    request[4..8].copy_from_slice(&seq.to_be_bytes());
                    let start = Instant::now();
                    ensure!(socket.send(&request)? == request.len(), "short UDP send");
                    let mut has_stale = false;

                    loop {
                        let n = match socket.recv(&mut reply) {
                            Ok(n) => n,
                            Err(e) => match e.kind() {
                                ErrorKind::WouldBlock | ErrorKind::TimedOut => break,
                                _ => return Err(e.into()),
                            },
                        };

                        let rtt = start.elapsed();

                        ensure!(
                            n == request.len() && reply[..4] == request[..4],
                            "invalid UDP reply"
                        );

                        if reply[4..8] < request[4..8] {
                            sample.stale += 1;
                            let remaining = timeout.saturating_sub(rtt);

                            if remaining.is_zero() {
                                break;
                            }

                            socket.set_read_timeout(Some(remaining))?;
                            has_stale = true;
                            continue;
                        }

                        ensure!(
                            reply[..n] == request,
                            "invalid UDP echo for client {id}, request {seq}"
                        );

                        if rtt <= timeout {
                            sample.replies += 1;
                            sample.total += rtt;
                            sample.max = sample.max.max(rtt);
                            last_reply = Instant::now();
                        }

                        break;
                    }

                    if has_stale {
                        socket.set_read_timeout(Some(timeout))?;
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

        drop(ready);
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
    fn late_echo_does_not_satisfy_the_next_request() -> Result<()> {
        let socket = UdpSocket::bind("127.0.0.1:0")?;
        socket.set_read_timeout(Some(Duration::from_secs(2)))?;

        let load = UdpLoad {
            address: socket.local_addr()?,
            local: None,
            clients: 1,
            requests_per_client: 2,
            timeout_ms: 100,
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
        assert_eq!(result["lost"], 1);
        assert_eq!(result["replies"], 1);
        assert_eq!(result["stale"], 1);
        assert_eq!(result["loss_percent"], 50.);
        Ok(())
    }
}
