//! Single-shot TCP echo using Arctic's ordinary and provided receive buffers.

#[path = "../../../benches/support/profile.rs"]
mod profile;

use std::io::{self, Read, Write};
use std::os::fd::OwnedFd;
use std::os::unix::net::UnixStream;
use std::process;
use std::thread::Builder;

use anyhow::{Context, Result, ensure};
use arctic_rt::acquire_provided_group;
use arctic_rt::buffer::{BufferView, SliceTrait};
use arctic_rt::io::traits::{Device, SocketDevice};
use arctic_rt::io::{SharedFd, TcpListener};
use arctic_rt::op::Op;
use net_benches::{ARCTIC_BACKLOG, BufferMode, BufferServer, parameters, sockets};
use serde_json::json;

use crate::profile::Profile;

#[derive(Debug, Default)]
struct Counts {
    reads: u64,
    bytes: u64,
    exhausted: u64,
}

async fn verify_incremental(buffer_bytes: usize) -> Result<()> {
    // Probe a separate size class so the first measured receive starts at offset zero.
    let size = if buffer_bytes <= 4096 { 8192 } else { 4096 };
    let (mut sender, receiver) = UnixStream::pair()?;
    let fd = SharedFd::from(OwnedFd::from(receiver));

    let mut read = async |byte| -> Result<_> {
        sender.write_all(&[byte])?;
        let group = acquire_provided_group(size)?;
        let (_, view) = Op::recv_provided(&fd, group).await??;
        let view = view.context("missing provided buffer during probe")?;
        ensure!(view.as_ref() == [byte], "invalid probe data");
        Ok(view)
    };

    // Keep both views alive so a recycled ID cannot look like incremental reuse.
    let first = read(1).await?;
    let second = read(2).await?;
    let is_shared = first.ring().id() == second.ring().id() && first.idx() == second.idx();

    ensure!(
        is_shared,
        "Arctic did not observe incremental provided buffers"
    );

    Ok(())
}

async fn echo<B: BufferView>(fd: &SharedFd, buffer: B, len: usize) -> Result<B> {
    let mut pending = buffer.slice(..len)?;

    while !pending.is_empty() {
        let (result, returned) = Op::send(fd, pending, libc::MSG_NOSIGNAL).await?;
        let sent = result?;
        ensure!(sent > 0, "send made no progress");
        pending = returned.slice(sent..)?;
    }

    Ok(pending.into_inner())
}

async fn receive(fd: SharedFd, server: BufferServer) -> Result<Counts> {
    let mut counts = Counts::default();

    let mut plain = match server.mode {
        BufferMode::Plain => vec![0; server.buffer_bytes],
        BufferMode::Provided => Vec::new(),
    };

    loop {
        let n = match server.mode {
            BufferMode::Plain => {
                let (result, buffer) = Op::recv(&fd, plain, 0).await?;
                let n = result?;
                plain = echo(&fd, buffer, n).await?;
                n
            }
            BufferMode::Provided => {
                let group = acquire_provided_group(server.buffer_bytes)?;

                let (n, view) = match Op::recv_provided(&fd, group).await? {
                    Err(error) if error.raw_os_error() == Some(libc::ENOBUFS) => {
                        counts.exhausted += 1;
                        continue;
                    }
                    result => result?,
                };

                if n > 0 {
                    echo(&fd, view.context("missing provided buffer")?, n).await?;
                }

                n
            }
        };

        if n == 0 {
            return Ok(counts);
        }

        counts.reads += 1;
        counts.bytes += n as u64;
    }
}

async fn run(server: BufferServer) -> Result<()> {
    if server.mode == BufferMode::Provided {
        verify_incremental(server.buffer_bytes).await?;
    }

    let listener = TcpListener::bind(server.address, ARCTIC_BACKLOG).await?;
    let socket = sockets::bound(libc::IPPROTO_TCP);
    writeln!(io::stdout(), "READY")?;
    io::stdout().flush()?;
    let mut tasks = Vec::with_capacity(server.connections);

    for _ in 0..server.connections {
        let (stream, _) = listener.accept().await?;

        stream
            .as_socket()
            .set_option(libc::IPPROTO_TCP, libc::TCP_NODELAY, 1, 0)
            .await?;

        tasks.push(arctic_rt::spawn(receive(stream.fd().clone(), server))?);
    }

    let mut total = Counts::default();

    for task in tasks {
        let counts = task.await??;
        total.reads += counts.reads;
        total.bytes += counts.bytes;
        total.exhausted += counts.exhausted;
    }

    let report = json!({
        "socket": socket, "received_bytes": total.bytes, "results": total.reads,
        "submissions": total.reads + total.exhausted + server.connections as u64,
        "buffer_exhaustions": total.exhausted,
    });

    writeln!(io::stdout(), "{report}")?;
    Ok(())
}

fn main() -> Result<()> {
    let server = parameters()?;

    Builder::new().spawn(|| {
        let _ = io::stdin().read(&mut [0]);
        process::exit(1);
    })?;

    let result = Profile::Matched.arctic().build()?.block_on(run(server))?;

    if let Err(error) = result {
        let report = json!({"error": format!("{error:#}")});
        writeln!(io::stdout(), "{report}")?;
    }

    Ok(())
}
