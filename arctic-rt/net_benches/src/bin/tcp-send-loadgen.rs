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

fn run(load: SendLoad) -> Result<Value> {
    let mut streams = Vec::with_capacity(load.connections);

    for _ in 0..load.connections {
        let stream = TcpStream::connect_timeout(&load.address, TIMEOUT)?;
        configure(&stream)?;
        streams.push(stream);
    }

    let mut control = streams.first().context("no TCP streams")?.try_clone()?;
    let mut token = [0];
    control.read_exact(&mut token)?;
    ensure!(token == *b"R", "invalid ready handshake");
    let socket = sockets::client(&control, libc::IPPROTO_TCP);

    let elapsed = thread::scope(|scope| -> Result<_> {
        let (ready, waiting) = mpsc::channel();
        let mut workers = Vec::with_capacity(load.connections);

        for mut stream in streams {
            let ready = ready.clone();

            let worker = Builder::new().spawn_scoped(scope, move || -> Result<_> {
                let mut buffer = vec![0; 65536];
                let expected = vec![0x5a; buffer.len()];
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
                Ok(finished)
            })?;

            workers.push(worker);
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

        for worker in workers {
            let finished = worker.join().map_err(|_| anyhow!("receiver panicked"))??;
            last = last.max(finished);
        }

        Ok(last.duration_since(start))
    })?;

    Ok(json!({
        "socket": socket, "received_bytes": load.connections * load.bytes_per_connection,
        "elapsed_s": elapsed.as_secs_f64(),
    }))
}
