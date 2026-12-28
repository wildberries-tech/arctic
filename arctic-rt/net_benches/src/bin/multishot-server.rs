#[path = "../../../benches/support/profile.rs"]
mod profile;

use std::io::{self, Read, Write};
use std::process;
use std::sync::atomic::{AtomicU64, Ordering};
use std::thread::Builder;

use anyhow::{Result, ensure};
use arctic_rt::acquire_provided_group;
use arctic_rt::buffer::{BufferView, SliceTrait};
use arctic_rt::io::traits::{Device, SocketDevice};
use arctic_rt::io::{SharedFd, TcpListener, UdpSocket};
use arctic_rt::op::Op;
use net_benches::{ARCTIC_BACKLOG, MultiServer, MultiWork, client_address, parameters, sockets};
use serde_json::json;
use smol::stream::StreamExt;

use crate::profile::Profile;

static SUBMISSIONS: AtomicU64 = AtomicU64::new(0);
static RESULTS: AtomicU64 = AtomicU64::new(0);
static EXHAUSTED: AtomicU64 = AtomicU64::new(0);

fn ready(protocol: i32) -> Result<()> {
    let socket = sockets::bound(protocol);

    Builder::new().spawn(move || {
        let _ = io::stdin().read(&mut [0]);
        let results = RESULTS.load(Ordering::Relaxed);

        let report = json!({
            "socket": socket, "results": results,
            "submissions": SUBMISSIONS.load(Ordering::Relaxed),
            "buffer_exhaustions": EXHAUSTED.load(Ordering::Relaxed),
        });

        let _ = writeln!(io::stdout(), "{report}");
        process::exit(0);
    })?;

    writeln!(io::stdout(), "READY")?;
    io::stdout().flush()?;
    Ok(())
}

async fn echo<B: BufferView>(fd: &SharedFd, buf: B, len: usize, server: MultiServer) -> Result<B> {
    let is_udp = matches!(server.work, MultiWork::Udp { .. });

    ensure!(
        !is_udp || len == server.payload_bytes,
        "invalid datagram size"
    );

    RESULTS.fetch_add(1, Ordering::Relaxed);
    let mut pending = buf.slice(..len)?;

    while !pending.is_empty() {
        let (result, returned) = Op::send(fd, pending, libc::MSG_NOSIGNAL).await?;
        let sent = result?;
        ensure!(sent > 0 && (!is_udp || sent == len), "short send");
        pending = returned.slice(sent..)?;
    }

    Ok(pending.into_inner())
}

async fn receive(fd: SharedFd, server: MultiServer) -> Result<()> {
    let size = server.payload_bytes;
    let is_tcp = matches!(server.work, MultiWork::Tcp);

    if !server.is_multi {
        let mut buf = vec![0; size];

        loop {
            SUBMISSIONS.fetch_add(1, Ordering::Relaxed);
            let (result, returned) = Op::recv(&fd, buf, 0).await?;
            let len = result?;

            if is_tcp && len == 0 {
                return Ok(());
            }

            buf = echo(&fd, returned, len, server).await?;
        }
    }

    loop {
        let ring = acquire_provided_group(size)?;
        let mut chunks = Op::recv_multi(&fd, ring, 0)?;
        SUBMISSIONS.fetch_add(1, Ordering::Relaxed);
        let mut is_exhausted = false;

        while let Some(item) = chunks.next().await {
            let chunk = match item? {
                Err(error) if error.raw_os_error() == Some(libc::ENOBUFS) => {
                    EXHAUSTED.fetch_add(1, Ordering::Relaxed);
                    is_exhausted = true;
                    break;
                }
                result => result?,
            };

            let len = chunk.len();

            if is_tcp && len == 0 {
                return Ok(());
            }

            echo(&fd, chunk, len, server).await?;
        }

        if is_tcp && !is_exhausted {
            return Ok(());
        }
    }
}

fn spawn(fd: SharedFd, server: MultiServer) -> Result<()> {
    let task = arctic_rt::spawn(async move {
        if let Err(error) = receive(fd, server).await {
            eprintln!("receive loop failed: {error:#}");
            process::exit(1);
        }
    })?;

    drop(task);
    Ok(())
}

async fn run(server: MultiServer) -> Result<()> {
    if let MultiWork::Udp { peer, clients } = server.work {
        for index in 0..clients {
            let socket = UdpSocket::bind(client_address(server.address, index)?).await?;
            socket.connect(client_address(peer, index)?).await?;
            spawn(socket.fd().clone(), server)?;
        }

        ready(libc::IPPROTO_UDP)?;
        return std::future::pending().await;
    }

    let listener = TcpListener::bind(server.address, ARCTIC_BACKLOG).await?;
    ready(libc::IPPROTO_TCP)?;

    loop {
        let (stream, _) = listener.accept().await?;

        stream
            .as_socket()
            .set_option(libc::IPPROTO_TCP, libc::TCP_NODELAY, 1, 0)
            .await?;

        spawn(stream.fd().clone(), server)?;
    }
}

fn main() -> Result<()> {
    let server = parameters()?;
    Profile::Matched.arctic().build()?.block_on(run(server))?
}
