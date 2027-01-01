use std::cell::Cell;
use std::rc::Rc;

use anyhow::{Context, Error, Result, ensure};
use arctic_rt::acquire_provided_group;
use arctic_rt::buffer::{BufferView, SliceTrait, as_slice_from_view};
use arctic_rt::io::traits::{Device, SocketDevice};
use arctic_rt::io::{SharedFd, TcpListener, UdpSocket};
use arctic_rt::op::Op;
use common::proto::{MultiServer, MultiWork, WorkerReport};
use common::tcp::validate_uring_size;
use common::udp::{client_address, validate_clients};
use futures_channel::mpsc::{self, UnboundedSender};
use futures_lite::{StreamExt, future};
use serde_json::json;

use crate::control::{bound, ready};

const TCP_WARMUP: u8 = 0xff;
const TCP_WARMUP_END: u8 = 0xfe;
const UDP_WARMUP: u8 = 0x80;

#[derive(Debug, Default)]
struct Counts {
    submissions: Cell<u64>,
    results: Cell<u64>,
    exhausted: Cell<u64>,
}

impl Counts {
    fn submit(&self) {
        self.submissions.set(self.submissions.get() + 1);
    }
}

pub fn run(params: MultiServer) -> Result<WorkerReport> {
    match params.work {
        MultiWork::Tcp => validate_uring_size(params.payload_bytes)?,
        MultiWork::Udp { peer, clients } => {
            validate_clients(clients)?;

            ensure!(
                (8..=65507).contains(&params.payload_bytes),
                "invalid UDP payload size"
            );

            ensure!(
                params.address != peer && params.address.is_ipv4() == peer.is_ipv4(),
                "invalid UDP peers"
            );
        }
    }

    super::block_on(serve(params))
}

async fn echo<B: BufferView>(fd: &SharedFd, buf: B, len: usize, server: MultiServer) -> Result<B> {
    let is_udp = matches!(server.work, MultiWork::Udp { .. });

    ensure!(
        !is_udp || len == server.payload_bytes,
        "invalid datagram size"
    );

    let mut pending = buf.slice(..len)?;

    while !pending.is_empty() {
        let (result, returned) = Op::send(fd, pending, libc::MSG_NOSIGNAL).await?;
        let sent = result?;
        ensure!(sent > 0 && (!is_udp || sent == len), "short send");
        pending = returned.slice(sent..)?;
    }

    Ok(pending.into_inner())
}

async fn receive(fd: SharedFd, server: MultiServer, counts: &Counts) -> Result<()> {
    let size = server.payload_bytes;
    let is_tcp = matches!(server.work, MultiWork::Tcp);
    let mut is_measuring = false;

    // TCP drains all warm-up blocks before sequence zero. UDP can deliver late packets.
    let record = |is_measuring: &mut bool, first: u8| {
        let is_warmup = if is_tcp {
            !*is_measuring && matches!(first, TCP_WARMUP_END | TCP_WARMUP)
        } else {
            first & UDP_WARMUP != 0
        };

        if is_warmup {
            return false;
        }

        if !*is_measuring {
            // Include the receive already in flight at the phase boundary.
            counts.submit();
            *is_measuring = true;
        }

        counts.results.set(counts.results.get() + 1);
        true
    };

    if !server.is_multi {
        let mut buf = vec![0; size];

        loop {
            let (result, returned) = Op::recv(&fd, buf, 0).await?;
            let len = result?;

            if is_tcp && len == 0 {
                return Ok(());
            }

            let is_measured = returned
                .first()
                .is_some_and(|&byte| record(&mut is_measuring, byte));

            buf = echo(&fd, returned, len, server).await?;

            if is_measured {
                counts.submit();
            }
        }
    }

    loop {
        let ring = acquire_provided_group(size)?;
        let mut chunks = Op::recv_multi(&fd, ring, 0)?;

        if is_measuring {
            counts.submit();
        }

        let mut is_exhausted = false;

        while let Some(item) = chunks.next().await {
            let chunk = match item? {
                Err(error) if error.raw_os_error() == Some(libc::ENOBUFS) => {
                    if is_measuring {
                        counts.exhausted.set(counts.exhausted.get() + 1);
                    }

                    is_exhausted = true;
                    break;
                }
                result => result?,
            };

            let len = chunk.len();

            if is_tcp && len == 0 {
                return Ok(());
            }

            if let Some(&first) = as_slice_from_view(&chunk).first() {
                record(&mut is_measuring, first);
            }

            echo(&fd, chunk, len, server).await?;
        }

        if is_tcp && !is_exhausted {
            return Ok(());
        }
    }
}

fn spawn(
    fd: SharedFd,
    server: MultiServer,
    counts: &Rc<Counts>,
    errors: &UnboundedSender<Error>,
) -> Result<()> {
    let counts = Rc::clone(counts);
    let errors = errors.clone();

    let task = arctic_rt::spawn(async move {
        if let Err(error) = receive(fd, server, &counts).await {
            let _ = errors.unbounded_send(error);
        }
    })?;

    drop(task);
    Ok(())
}

async fn serve(server: MultiServer) -> Result<WorkerReport> {
    let counts = Rc::new(Counts::default());
    let (errors, mut failures) = mpsc::unbounded();

    let failed = async {
        let error = failures
            .next()
            .await
            .context("receive error channel closed")?;

        Err(error)
    };

    let socket = match server.work {
        MultiWork::Udp { peer, clients } => {
            for index in 0..clients {
                let socket = UdpSocket::bind(client_address(server.address, index)?).await?;
                socket.connect(client_address(peer, index)?).await?;
                spawn(socket.fd().clone(), server, &counts, &errors)?;
            }

            let socket = bound(libc::IPPROTO_UDP);
            future::or(failed, ready()?).await?;
            socket
        }
        MultiWork::Tcp => {
            let listener = TcpListener::bind(server.address, 1024).await?;
            let socket = bound(libc::IPPROTO_TCP);

            let accept = async {
                loop {
                    let (stream, _) = listener.accept().await?;

                    stream
                        .as_socket()
                        .set_option(libc::IPPROTO_TCP, libc::TCP_NODELAY, 1, 0)
                        .await?;

                    spawn(stream.fd().clone(), server, &counts, &errors)?;
                }
            };

            future::or(failed, future::or(ready()?, accept)).await?;
            socket
        }
    };

    let report = json!({
        "socket": socket,
        "results": counts.results.get(),
        "submissions": counts.submissions.get(),
        "buffer_exhaustions": counts.exhausted.get(),
    });

    Ok(WorkerReport(report))
}
