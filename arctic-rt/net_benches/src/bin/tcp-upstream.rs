use std::io::{self, Read, Write};
use std::net::{TcpListener, TcpStream};
use std::sync::atomic::{AtomicU64, Ordering};
use std::thread::Builder;

use anyhow::{Result, ensure};
use net_benches::traffic::configure;
use net_benches::{Traffic, Upstream, parameters};
use serde_json::json;

static ACCEPTED: AtomicU64 = AtomicU64::new(0);

fn main() -> Result<()> {
    let Upstream { address, traffic } = parameters()?;
    let listener = TcpListener::bind(address)?;

    Builder::new().spawn(move || {
        for incoming in listener.incoming() {
            let stream = match incoming {
                Ok(stream) => stream,
                Err(error) => {
                    eprintln!("upstream accept failed: {error}");
                    break;
                }
            };

            ACCEPTED.fetch_add(1, Ordering::Relaxed);

            let task = Builder::new().spawn(move || {
                if let Err(error) = handle(stream, traffic) {
                    eprintln!("upstream connection failed: {error:#}");
                }
            });

            if let Err(error) = task {
                eprintln!("upstream worker failed: {error}");
            }
        }
    })?;

    writeln!(io::stdout(), "READY")?;
    io::stdout().flush()?;

    let _ = io::stdin().read(&mut [0])?;
    let report = json!({"accepted": ACCEPTED.load(Ordering::Relaxed)});
    writeln!(io::stdout(), "{report}")?;
    Ok(())
}

fn handle(mut stream: TcpStream, traffic: Traffic) -> Result<()> {
    configure(&stream)?;
    stream.write_all(b"R")?;

    if traffic.profile.is_streaming() {
        return traffic.upstream(&stream);
    }

    let mut frame = vec![0; traffic.profile.payload_bytes()];

    for _ in 0..traffic.chunks {
        stream.read_exact(&mut frame)?;
        stream.write_all(&frame)?;
    }

    // Let the client initiate close so TIME_WAIT stays off the proxy's listening port.
    ensure!(stream.read(&mut [0])? == 0, "trailing request data");
    Ok(())
}
