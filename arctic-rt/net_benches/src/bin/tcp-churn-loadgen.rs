use std::io::{self, ErrorKind, Read, Write};
use std::net::{Shutdown, TcpStream};
use std::os::fd::AsRawFd;
use std::sync::mpsc;
use std::thread::{self, Builder};
use std::time::{Duration, Instant};

use anyhow::{Context, Result, anyhow, ensure};
use net_benches::ChurnLoad;
use net_benches::traffic::{TIMEOUT, configure, run_loadgen, wait_for_start};
use serde_json::{Value, json};

#[derive(Debug, Default)]
struct Timings {
    connect: Duration,
    cycle: Duration,
    longest: Duration,
    first_byte: Duration,
    completed: u64,
    errors: u64,
    incomplete: u64,
}

fn main() -> Result<()> {
    run_loadgen(run)
}

fn reset(stream: TcpStream) -> io::Result<()> {
    let linger = libc::linger {
        l_onoff: 1,
        l_linger: 0,
    };

    // SAFETY: The socket and linger value remain valid throughout setsockopt.
    let result = unsafe {
        libc::setsockopt(
            stream.as_raw_fd(),
            libc::SOL_SOCKET,
            libc::SO_LINGER,
            std::ptr::from_ref(&linger).cast(),
            size_of::<libc::linger>() as libc::socklen_t,
        )
    };

    if result != 0 {
        return Err(io::Error::last_os_error());
    }

    // Closing with zero linger sends RST instead of initiating a FIN handshake.
    drop(stream);
    Ok(())
}

fn cycle(load: ChurnLoad, request: &[u8], reply: &mut [u8]) -> Result<(Duration, Duration)> {
    let before = Instant::now();
    let mut stream = TcpStream::connect_timeout(&load.address, TIMEOUT)?;
    let connect = before.elapsed();
    configure(&stream)?;

    if let Some(response_bytes) = load.response_bytes {
        stream.write_all(request)?;
        stream.shutdown(Shutdown::Write)?;
        let start = Instant::now();
        let mut first = [0];
        stream.read_exact(&mut first)?;
        let first_byte = start.elapsed();
        let expected = !request.first().context("missing request tag")?;
        ensure!(first[0] == expected, "invalid first response byte");
        let mut remaining = response_bytes - 1;

        while remaining > 0 {
            let n = remaining.min(reply.len());
            stream.read_exact(&mut reply[..n])?;
            ensure!(
                reply[..n].iter().all(|&b| b == expected),
                "invalid half-close response"
            );
            remaining -= n;
        }

        ensure!(stream.read(&mut first)? == 0, "unexpected trailing data");
        return Ok((connect, first_byte));
    }

    if !request.is_empty() {
        stream.write_all(request)?;
        stream.read_exact(reply)?;
        ensure!(reply == request, "invalid echo");
    }

    if load.is_abrupt {
        reset(stream)?;
        return Ok((connect, Duration::ZERO));
    }

    // Wait for the peer's FIN so even an empty cycle exercises accept and close.
    stream.shutdown(Shutdown::Write)?;
    ensure!(stream.read(&mut [0])? == 0, "unexpected trailing data");
    Ok((connect, Duration::ZERO))
}

fn run(load: ChurnLoad) -> Result<Value> {
    ensure!(
        load.connections > 0 && load.cycles_per_client > 0,
        "empty churn workload"
    );

    if load.is_abrupt {
        ensure!(
            load.payload_bytes > 0 && load.response_bytes.is_none(),
            "abrupt close requires an echo"
        );
    }

    if let Some(size) = load.response_bytes {
        ensure!(
            load.payload_bytes > 0 && size > 0,
            "empty half-close payload"
        );
    }

    let (ready, waiting) = mpsc::channel();
    let mut total = Timings::default();

    let elapsed = thread::scope(|scope| -> Result<Duration> {
        let mut workers = Vec::with_capacity(load.connections);

        for id in 0..load.connections {
            let ready = ready.clone();

            let worker = Builder::new().spawn_scoped(scope, move || -> Result<_> {
                let mut request = vec![id as u8; load.payload_bytes];

                let reply_size = load
                    .response_bytes
                    .map_or(load.payload_bytes, |n| n.min(16384));

                let mut reply = vec![0; reply_size];
                let mut timings = Timings::default();
                wait_for_start(ready)?;

                for seq in 0..load.cycles_per_client {
                    if load.response_bytes.is_some() {
                        request.fill((id as u8).wrapping_add(seq as u8));
                    } else if let Some(first) = request.first_mut() {
                        *first = seq as u8;
                    }

                    let before = Instant::now();

                    let (connect, first_byte) = match cycle(load, &request, &mut reply) {
                        Ok(result) => result,
                        Err(error) if load.response_bytes.is_some() => {
                            timings.errors += 1;

                            let is_incomplete = error
                                .downcast_ref::<std::io::Error>()
                                .is_some_and(|e| e.kind() == ErrorKind::UnexpectedEof);

                            timings.incomplete += u64::from(is_incomplete);
                            eprintln!("client {id}, cycle {seq}: {error:#}");
                            break;
                        }
                        Err(error) => {
                            return Err(error).with_context(|| format!("client {id}, cycle {seq}"));
                        }
                    };

                    timings.first_byte += first_byte;
                    timings.completed += 1;

                    let duration = before.elapsed();
                    timings.connect += connect;
                    timings.cycle += duration;
                    timings.longest = timings.longest.max(duration);
                }

                Ok((timings, Instant::now()))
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
            let result = worker
                .join()
                .map_err(|_| anyhow!("churn client panicked"))?;
            let (timings, finished) = result?;
            total.first_byte += timings.first_byte;
            total.completed += timings.completed;
            total.errors += timings.errors;
            total.incomplete += timings.incomplete;
            total.connect += timings.connect;
            total.cycle += timings.cycle;
            total.longest = total.longest.max(timings.longest);
            end = end.max(finished);
        }

        Ok(end - before)
    })?;

    let count = total.completed;
    let seconds = elapsed.as_secs_f64();

    if let Some(size) = load.response_bytes {
        let samples = count.max(1) as f64;

        return Ok(json!({
            "completed_connections": count,
            "errors": total.errors,
            "incomplete_responses": total.incomplete,
            "elapsed_s": seconds,
            "connections_per_s": count as f64 / seconds,
            "response_bytes_per_s": count as f64 * size as f64 / seconds,
            "mean_ttfb_us": total.first_byte.as_secs_f64() * 1e6 / samples,
            "mean_cycle_us": total.cycle.as_secs_f64() * 1e6 / samples,
        }));
    }

    Ok(json!({
        "completed_connections": count,
        "elapsed_s": seconds,
        "connections_per_s": count as f64 / seconds,
        "mean_connect_us": total.connect.as_secs_f64() * 1e6 / count as f64,
        "mean_cycle_us": total.cycle.as_secs_f64() * 1e6 / count as f64,
        "max_cycle_us": total.longest.as_secs_f64() * 1e6,
    }))
}

////////////////////////////////////////////////////////////////////////////////

#[cfg(test)]
mod tests {
    use std::io::{Read, Write};
    use std::net::TcpListener;
    use std::thread;

    use anyhow::{Result, anyhow};
    use net_benches::ChurnLoad;
    use net_benches::traffic::configure;
    use test_case::test_case;

    use super::run;

    #[test_case(&[255], 1; "truncated response")]
    #[test_case(&[255, 255, 255], 0; "trailing data")]
    #[test_case(&[255, 0], 0; "corrupt response")]
    fn detects_bad_half_close_responses(data: &'static [u8], incomplete: u64) -> Result<()> {
        let listener = TcpListener::bind("127.0.0.1:0")?;

        let load = ChurnLoad {
            address: listener.local_addr()?,
            connections: 1,
            cycles_per_client: 1,
            payload_bytes: 4,
            response_bytes: Some(2),
            is_abrupt: false,
        };

        let peer = thread::spawn(move || -> Result<()> {
            let (mut stream, _) = listener.accept()?;
            configure(&stream)?;
            let mut request = Vec::new();
            stream.read_to_end(&mut request)?;
            assert_eq!(request, [0; 4]);
            stream.write_all(data)?;
            Ok(())
        });

        let result = run(load)?;
        peer.join().map_err(|_| anyhow!("test peer panicked"))??;
        assert_eq!(result["completed_connections"], 0);
        assert_eq!(result["errors"], 1);
        assert_eq!(result["incomplete_responses"], incomplete);
        Ok(())
    }
}
