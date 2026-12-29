use std::io::{Read, Write};
use std::net::TcpStream;
use std::sync::mpsc;
use std::thread::{self, Builder};
use std::time::Instant;

use anyhow::{Context, Result, anyhow, ensure};
use net_benches::traffic::{TIMEOUT, configure, run_loadgen, wait_for_start};
use net_benches::{SendLoad, sockets};
use serde_json::{Value, json};

fn main() -> Result<()> {
    run_loadgen(run)
}

fn drain_warmup(stream: &mut TcpStream, buffer: &mut [u8], expected: &[u8]) -> Result<u64> {
    let mut bytes = 0;

    loop {
        let n = stream.read(buffer)?;
        ensure!(n > 0, "EOF before warmup marker");

        // Only 0x5a precedes R. No timed data can follow it until we send S.
        let is_ready = buffer[n - 1] == b'R';
        let payload = n - usize::from(is_ready);

        ensure!(
            buffer[..payload] == expected[..payload],
            "invalid warmup payload"
        );

        bytes += payload as u64;

        if is_ready {
            return Ok(bytes);
        }
    }
}

fn run(load: SendLoad) -> Result<Value> {
    let mut streams = Vec::with_capacity(load.connections);

    for _ in 0..load.connections {
        let stream = TcpStream::connect_timeout(&load.address, TIMEOUT)?;
        configure(&stream)?;
        streams.push(stream);
    }

    let mut control = streams.first().context("no TCP streams")?.try_clone()?;

    if load.warmup_ms == 0 {
        let mut token = [0];
        control.read_exact(&mut token)?;
        ensure!(token == *b"R", "invalid ready handshake");
    }
    let socket = sockets::client(&control, libc::IPPROTO_TCP);

    let (elapsed, warmup_bytes) = thread::scope(|scope| -> Result<_> {
        let (ready, waiting) = mpsc::channel();
        let mut workers = Vec::with_capacity(load.connections);

        for mut stream in streams {
            let ready = ready.clone();

            let worker = Builder::new().spawn_scoped(scope, move || -> Result<_> {
                let mut buffer = vec![0; 65536];
                let expected = vec![0x5a; buffer.len()];

                let warmup_bytes = if load.warmup_ms > 0 {
                    drain_warmup(&mut stream, &mut buffer, &expected)?
                } else {
                    0
                };

                wait_for_start(ready)?;
                let mut remaining = load.bytes_per_connection;

                while remaining > 0 {
                    let n = remaining.min(buffer.len());
                    stream.read_exact(&mut buffer[..n])?;
                    ensure!(buffer[..n] == expected[..n], "invalid payload");
                    remaining -= n;
                }

                let finished = Instant::now();
                ensure!(stream.read(&mut [0])? == 0, "unexpected trailing bytes");
                Ok((finished, warmup_bytes))
            })?;

            workers.push(worker);
        }

        if load.warmup_ms > 0 {
            control.write_all(b"W")?;
        }

        drop(ready);
        let signals: Vec<_> = waiting.into_iter().collect();
        ensure!(signals.len() == load.connections, "missing receiver");

        for signal in signals {
            signal.send(())?;
        }

        let start = Instant::now();
        control.write_all(b"S")?;
        let mut last = start;
        let mut warmup_bytes = 0;

        for worker in workers {
            let (finished, bytes) = worker.join().map_err(|_| anyhow!("receiver panicked"))??;
            last = last.max(finished);
            warmup_bytes += bytes;
        }

        Ok((last.duration_since(start), warmup_bytes))
    })?;

    Ok(json!({
        "socket": socket, "received_bytes": load.connections * load.bytes_per_connection,
        "elapsed_s": elapsed.as_secs_f64(), "warmup_bytes": warmup_bytes,
    }))
}
