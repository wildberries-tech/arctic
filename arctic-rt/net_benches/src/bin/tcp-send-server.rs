#[path = "../../../benches/support/profile.rs"]
mod profile;

use std::io::{self, Read, Write};
use std::process;
use std::thread::Builder;
use std::time::{Duration, Instant};

use anyhow::{Context, Result, ensure};
use arctic_rt::buffer::SliceTrait;
use arctic_rt::io::traits::{Device, SocketDevice};
use arctic_rt::io::{SharedFd, TcpListener};
use arctic_rt::op::Op;
use net_benches::traffic::process_cpu;
use net_benches::{ARCTIC_BACKLOG, SendLoad, SendMode, parameters, sockets};
use serde_json::json;

use crate::profile::Profile;

async fn transmit(
    fd: &SharedFd,
    mut buffer: Vec<u8>,
    mode: SendMode,
    payloads: usize,
) -> Result<(Vec<u8>, usize)> {
    let mut operations = 0;

    for _ in 0..payloads {
        let mut pending = buffer.slice(..)?;

        while !pending.is_empty() {
            // Arctic returns the same buffer only after the kernel releases it.
            let (result, returned) = match mode {
                SendMode::Send => Op::send(fd, pending, libc::MSG_NOSIGNAL).await?,
                SendMode::SendZc => Op::send_zc(fd, pending, libc::MSG_NOSIGNAL, 0).await?,
            };

            let sent = result.with_context(|| mode.name())?;
            ensure!(sent > 0, "send made no progress");
            pending = returned.slice(sent..)?;
            operations += 1;
        }

        buffer = pending.into_inner();
    }

    Ok((buffer, operations))
}

async fn ready(fd: &SharedFd) -> Result<()> {
    let (sent, _) = Op::send(fd, vec![b'R'], libc::MSG_NOSIGNAL).await?;
    ensure!(sent? == 1, "ready handshake failed");
    Ok(())
}

async fn warmup(
    fd: SharedFd,
    mut buffer: Vec<u8>,
    load: SendLoad,
) -> Result<(SharedFd, Vec<u8>, u64)> {
    let duration = Duration::from_millis(load.warmup_ms);
    let payloads = 65536_usize.div_ceil(load.payload_bytes);
    let mut bytes = 0;
    let start = Instant::now();

    loop {
        (buffer, _) = transmit(&fd, buffer, load.mode, payloads).await?;
        bytes += (payloads * load.payload_bytes) as u64;

        if start.elapsed() >= duration {
            break;
        }
    }

    ready(&fd).await?;
    Ok((fd, buffer, bytes))
}

async fn run(load: SendLoad) -> Result<()> {
    let listener = TcpListener::bind(load.address, ARCTIC_BACKLOG).await?;
    let mut streams = Vec::with_capacity(load.connections);
    writeln!(io::stdout(), "READY")?;
    io::stdout().flush()?;

    for _ in 0..load.connections {
        let (stream, _) = listener.accept().await?;

        stream
            .as_socket()
            .set_option(libc::IPPROTO_TCP, libc::TCP_NODELAY, 1, 0)
            .await?;
        streams.push((stream.fd().clone(), vec![0x5a; load.payload_bytes]));
    }

    let (control, _) = streams.first().context("no TCP streams")?;
    let socket = sockets::client(control, libc::IPPROTO_TCP);
    let mut warmup_bytes = 0;

    if load.warmup_ms == 0 {
        ready(control).await?;
    } else {
        let (received, token) = Op::recv(control, vec![0], 0).await?;
        ensure!(received? == 1 && token == b"W", "invalid warmup handshake");
        let mut tasks = Vec::with_capacity(load.connections);

        for (fd, buffer) in streams.drain(..) {
            tasks.push(arctic_rt::spawn(warmup(fd, buffer, load))?);
        }

        for task in tasks {
            let (fd, buffer, bytes) = task.await??;
            streams.push((fd, buffer));
            warmup_bytes += bytes;
        }
    }

    let (control, _) = streams.first().context("no TCP streams")?;
    let (received, token) = Op::recv(control, vec![0], 0).await?;
    ensure!(received? == 1 && token == b"S", "invalid start handshake");

    let mut tasks = Vec::with_capacity(load.connections);
    let start = process_cpu()?;

    let payloads = load.bytes_per_connection / load.payload_bytes;

    for (fd, buffer) in streams {
        let task = arctic_rt::spawn(async move {
            let (_, operations) = transmit(&fd, buffer, load.mode, payloads).await?;
            Ok::<_, anyhow::Error>(operations)
        })?;

        tasks.push(task);
    }

    let mut operations = 0;

    for task in tasks {
        operations += task.await??;
    }

    let cpu = process_cpu()?.saturating_sub(start);
    let report = json!({
        "socket": socket, "operations": operations, "cpu_s": cpu.as_secs_f64(),
        "sent_bytes": load.connections * load.bytes_per_connection,
        "warmup_bytes": warmup_bytes,
    });

    writeln!(io::stdout(), "{report}")?;
    Ok(())
}

fn main() -> Result<()> {
    let load = parameters()?;

    // The orchestrator closes stdin on startup failure or disconnect.
    Builder::new().spawn(|| {
        let _ = io::stdin().read(&mut [0]);
        process::exit(1);
    })?;

    let result = Profile::Matched.arctic().build()?.block_on(run(load))?;

    if let Err(error) = result {
        // Preserve kernel errors for the report even when the receiver observes EOF first.
        let report = json!({"error": format!("{error:#}")});
        writeln!(io::stdout(), "{report}")?;
    }

    Ok(())
}
