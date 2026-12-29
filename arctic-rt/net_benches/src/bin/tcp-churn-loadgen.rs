use std::io::{self, ErrorKind};
use std::os::fd::AsRawFd;
use std::time::{Duration, Instant};

use anyhow::{Context, Result, ensure};
use net_benches::ChurnLoad;
use net_benches::loadgen::{Gate, Participant, run_loadgen, timed};
use serde_json::{Value, json};
use tokio::io::{AsyncReadExt, AsyncWriteExt};
use tokio::net::TcpStream;
use tokio::task::{JoinSet, spawn_blocking};
use tokio::time::sleep;

// FIN cycles can leave both the client and the proxy with ports in TIME_WAIT.
// Pace a limited extra burst across the warmup, allowing at least one cycle per worker.
const WARMUP_PORT_BUDGET: usize = 4096;

#[derive(Debug, Default)]
struct Timings {
    warmup_connections: u64,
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

async fn cycle(load: ChurnLoad, request: &[u8], reply: &mut [u8]) -> Result<(Duration, Duration)> {
    let before = Instant::now();
    let mut stream = timed(TcpStream::connect(load.address)).await?;
    let connect = before.elapsed();
    stream.set_nodelay(true)?;

    if let Some(response_bytes) = load.response_bytes {
        timed(stream.write_all(request)).await?;
        timed(stream.shutdown()).await?;
        let start = Instant::now();
        let mut first = [0];
        timed(stream.read_exact(&mut first)).await?;
        let first_byte = start.elapsed();
        let expected = !request.first().context("missing request tag")?;
        ensure!(first[0] == expected, "invalid first response byte");
        let mut remaining = response_bytes - 1;

        while remaining > 0 {
            let n = remaining.min(reply.len());
            timed(stream.read_exact(&mut reply[..n])).await?;
            ensure!(
                reply[..n].iter().all(|&b| b == expected),
                "invalid half-close response"
            );
            remaining -= n;
        }

        ensure!(
            timed(stream.read(&mut first)).await? == 0,
            "unexpected trailing data"
        );
        return Ok((connect, first_byte));
    }

    if !request.is_empty() {
        timed(stream.write_all(request)).await?;
        timed(stream.read_exact(reply)).await?;
        ensure!(reply == request, "invalid echo");
    }

    if load.is_abrupt {
        reset(stream)?;
        return Ok((connect, Duration::ZERO));
    }

    // Wait for the peer's FIN so even an empty cycle exercises accept and close.
    timed(stream.shutdown()).await?;
    ensure!(
        timed(stream.read(&mut [0])).await? == 0,
        "unexpected trailing data"
    );
    Ok((connect, Duration::ZERO))
}

fn tag_request(load: ChurnLoad, request: &mut [u8], id: usize, seq: u8) {
    if load.response_bytes.is_some() {
        request.fill((id as u8).wrapping_add(seq));
    } else if let Some(first) = request.first_mut() {
        *first = seq;
    }
}

async fn warmup(load: ChurnLoad, id: usize, request: &mut [u8], reply: &mut [u8]) -> Result<u64> {
    if load.warmup_ms == 0 {
        return Ok(0);
    }

    let duration = Duration::from_millis(load.warmup_ms);
    let limit = (WARMUP_PORT_BUDGET / load.connections).max(1) as u32;
    let start = Instant::now();
    let mut completed = 0;

    for seq in 0..limit {
        tag_request(load, request, id, seq as u8);

        cycle(load, request, reply)
            .await
            .with_context(|| format!("client {id}, warmup cycle {seq}"))?;

        completed += 1;
        let target = duration * (seq + 1) / limit;
        let delay = target.saturating_sub(start.elapsed());

        if !delay.is_zero() {
            sleep(delay).await;
        }

        if start.elapsed() >= duration {
            break;
        }
    }

    Ok(completed)
}

async fn client(
    load: ChurnLoad,
    id: usize,
    participant: Participant,
) -> Result<(Timings, Instant)> {
    let mut request = vec![id as u8; load.payload_bytes];

    let reply_size = load
        .response_bytes
        .map_or(load.payload_bytes, |n| n.min(16384));

    let mut reply = vec![0; reply_size];

    let mut timings = Timings {
        warmup_connections: warmup(load, id, &mut request, &mut reply).await?,
        ..Timings::default()
    };

    participant.wait().await?;

    for seq in 0..load.cycles_per_client {
        tag_request(load, &mut request, id, seq as u8);

        let before = Instant::now();

        let (connect, first_byte) = match cycle(load, &request, &mut reply).await {
            Ok(result) => result,
            Err(error) if load.response_bytes.is_some() => {
                timings.errors += 1;

                let is_incomplete = error
                    .downcast_ref::<io::Error>()
                    .is_some_and(|e| e.kind() == ErrorKind::UnexpectedEof);

                timings.incomplete += u64::from(is_incomplete);

                spawn_blocking(move || eprintln!("client {id}, cycle {seq}: {error:#}")).await?;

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
}

async fn run(load: ChurnLoad) -> Result<Value> {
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

    let gate = Gate::new();
    let mut tasks = JoinSet::new();

    for id in 0..load.connections {
        tasks.spawn(client(load, id, gate.participant()));
    }

    let before = gate.start(&mut tasks).await?;
    let mut end = before;
    let mut total = Timings::default();

    while let Some(result) = tasks.join_next().await {
        let (timings, finished) = result??;
        total.warmup_connections += timings.warmup_connections;
        total.first_byte += timings.first_byte;
        total.completed += timings.completed;
        total.errors += timings.errors;
        total.incomplete += timings.incomplete;
        total.connect += timings.connect;
        total.cycle += timings.cycle;
        total.longest = total.longest.max(timings.longest);
        end = end.max(finished);
    }

    let elapsed = end - before;
    let count = total.completed;
    let seconds = elapsed.as_secs_f64();

    if let Some(size) = load.response_bytes {
        let samples = count.max(1) as f64;

        return Ok(json!({
            "completed_connections": count,
            "warmup_connections": total.warmup_connections,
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
        "warmup_connections": total.warmup_connections,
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
    use std::time::Duration;

    use anyhow::{Result, anyhow};
    use net_benches::ChurnLoad;
    use net_benches::traffic::configure;
    use test_case::test_case;
    use tokio::runtime::Runtime;

    use super::run;

    #[test_case(None, false; "echo")]
    #[test_case(None, true; "abrupt")]
    #[test_case(Some(1), false; "half close")]
    fn excludes_warmup(response_bytes: Option<usize>, is_abrupt: bool) -> Result<()> {
        let listener = TcpListener::bind("127.0.0.1:0")?;

        let load = ChurnLoad {
            address: listener.local_addr()?,
            connections: 1,
            cycles_per_client: 1,
            warmup_ms: 1,
            payload_bytes: 1,
            response_bytes,
            is_abrupt,
        };

        let peer = thread::spawn(move || -> Result<()> {
            for _ in 0..2 {
                let (mut stream, _) = listener.accept()?;
                configure(&stream)?;
                let mut request = [0];
                stream.read_exact(&mut request)?;
                assert_eq!(request, [0]);

                // Keep the first cycle in flight for the entire warmup interval.
                thread::sleep(Duration::from_millis(load.warmup_ms));

                if response_bytes.is_some() {
                    assert_eq!(stream.read(&mut [0])?, 0);
                    request[0] = !request[0];
                }

                stream.write_all(&request)?;
            }

            Ok(())
        });

        let result = Runtime::new()?.block_on(run(load))?;
        peer.join().map_err(|_| anyhow!("test peer panicked"))??;
        assert_eq!(result["warmup_connections"], 1);
        assert_eq!(result["completed_connections"], 1);
        Ok(())
    }

    #[test_case(&[255], 1; "truncated response")]
    #[test_case(&[255, 255, 255], 0; "trailing data")]
    #[test_case(&[255, 0], 0; "corrupt response")]
    fn detects_bad_half_close_responses(data: &'static [u8], incomplete: u64) -> Result<()> {
        let listener = TcpListener::bind("127.0.0.1:0")?;

        let load = ChurnLoad {
            address: listener.local_addr()?,
            connections: 1,
            cycles_per_client: 1,
            warmup_ms: 0,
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

        let result = Runtime::new()?.block_on(run(load))?;
        peer.join().map_err(|_| anyhow!("test peer panicked"))??;
        assert_eq!(result["warmup_connections"], 0);
        assert_eq!(result["completed_connections"], 0);
        assert_eq!(result["errors"], 1);
        assert_eq!(result["incomplete_responses"], incomplete);
        Ok(())
    }
}
