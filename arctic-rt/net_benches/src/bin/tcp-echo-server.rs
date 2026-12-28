#[path = "../../../benches/support/profile.rs"]
mod profile;

use std::fs;
use std::io::{self, Read, Write};
use std::net::{Shutdown, SocketAddr};
use std::process;
use std::rc::Rc;
use std::sync::atomic::{AtomicBool, AtomicU64, Ordering};
use std::thread::{self, Builder};
use std::time::{Duration, Instant};

use anyhow::{Context, Result, anyhow, ensure};

use arctic_rt::io::SharedFd;
use arctic_rt::io::traits::{Device, SocketDevice};
use arctic_rt::op::Op;
use monoio::io::{AsyncReadRent, AsyncWriteRent, Splitable};
use net_benches::traffic::PendingRequest;
use net_benches::{
    ARCTIC_BACKLOG, HalfClose, Runtime, TCP_BUFFER_BYTES as BUFFER_SIZE, TcpServer, parameters,
    sockets,
};
use serde_json::{Value, json};
use smol::LocalExecutor;
use smol::future::try_zip;
use smol::io::{AsyncRead, AsyncReadExt, AsyncWrite, AsyncWriteExt};
use tokio::task::LocalSet;

use crate::profile::Profile;

static ACCEPTED: AtomicU64 = AtomicU64::new(0);
static IS_ABRUPT: AtomicBool = AtomicBool::new(false);
static RESETS: AtomicU64 = AtomicU64::new(0);

fn notify_ready() -> io::Result<()> {
    writeln!(io::stdout(), "READY")?;
    io::stdout().flush()
}

fn process_cpu() -> Result<Duration> {
    let mut time = libc::timespec {
        tv_sec: 0,
        tv_nsec: 0,
    };

    // SAFETY: clock_gettime writes to a valid timespec and retains no pointer.
    if unsafe { libc::clock_gettime(libc::CLOCK_PROCESS_CPUTIME_ID, &mut time) } != 0 {
        return Err(io::Error::last_os_error().into());
    }

    Ok(Duration::new(time.tv_sec as u64, time.tv_nsec as u32))
}

fn idle_metrics(input: &mut impl Read) -> Result<Value> {
    let start = Instant::now();
    let cpu = process_cpu()?;
    notify_ready()?;
    let mut command = [0];
    input.read_exact(&mut command)?;
    ensure!(command == *b"S", "expected idle stop command");
    let consumed = process_cpu()?.saturating_sub(cpu);
    let elapsed = start.elapsed().as_secs_f64();

    // Sample memory while all sockets are still idle, outside the CPU interval.
    let rollup = fs::read_to_string("/proc/self/smaps_rollup")?;

    let rss_kib: u64 = rollup
        .lines()
        .find_map(|line| line.strip_prefix("Rss:"))
        .and_then(|rss| rss.split_whitespace().next())
        .context("missing process RSS")?
        .parse()?;

    Ok(json!({
        "idle_s": elapsed,
        "idle_cpu_percent": consumed.as_secs_f64() * 100. / elapsed,
        "rss_kib": rss_kib,
    }))
}

fn control(socket: Value) -> Result<()> {
    let mut input = io::stdin().lock();
    let mut command = [0];
    let mut report = json!({});

    if input.read(&mut command)? != 0 {
        ensure!(command == *b"I", "expected idle start command");
        report = idle_metrics(&mut input)?;
        notify_ready()?;
        ensure!(input.read(&mut command)? == 0, "expected shutdown");
    }

    let accepted = ACCEPTED.load(Ordering::Relaxed);

    if IS_ABRUPT.load(Ordering::Relaxed) {
        // The SSH stop signal can overtake the last RST on the data network.
        let start = Instant::now();

        while RESETS.load(Ordering::Relaxed) < accepted && start.elapsed() < Duration::from_secs(2)
        {
            thread::sleep(Duration::from_millis(1));
        }

        report["resets"] = json!(RESETS.load(Ordering::Relaxed));
    }

    report["socket"] = socket;
    report["accepted"] = json!(accepted);
    writeln!(io::stdout(), "{report}")?;
    Ok(())
}

fn ready() -> io::Result<()> {
    let socket = sockets::bound(libc::IPPROTO_TCP);

    // SSH disconnects stop the server even if the orchestrator crashes.
    Builder::new().spawn(move || {
        if let Err(error) = control(socket) {
            eprintln!("server control failed: {error:#}");
            process::exit(1);
        }

        process::exit(0);
    })?;

    notify_ready()
}

async fn connection(future: impl Future<Output = Result<()>>) {
    if let Err(error) = future.await {
        let is_reset = error
            .downcast_ref::<io::Error>()
            .is_some_and(|e| e.kind() == io::ErrorKind::ConnectionReset);

        if IS_ABRUPT.load(Ordering::Relaxed) && is_reset {
            RESETS.fetch_add(1, Ordering::Relaxed);
        } else {
            eprintln!("connection failed: {error:#}");
        }
    }
}

// Each executor has its own task handle and detach semantics.
async fn serve<S>(
    accept: impl AsyncFn() -> Result<S>,
    spawn: impl Fn(S) -> Result<()>,
) -> Result<()> {
    ready()?;

    loop {
        let stream = accept().await?;
        ACCEPTED.fetch_add(1, Ordering::Relaxed);
        spawn(stream)?;
    }
}

// Each pump owns one bounded buffer. EOF closes only the destination's write half.
async fn route<S, R, W>(
    client: S,
    server: TcpServer,
    connect: impl AsyncFnOnce(SocketAddr) -> Result<S>,
    split: impl AsyncFn(S) -> Result<(R, W)>,
    pump: impl AsyncFn(R, W, Option<HalfClose>) -> Result<()>,
) -> Result<()> {
    let (client_rx, client_tx) = split(client).await?;

    let Some(address) = server.upstream else {
        return pump(client_rx, client_tx, server.half_close).await;
    };

    let (backend_rx, backend_tx) = split(connect(address).await?).await?;
    let upload = pump(client_rx, backend_tx, None);
    let download = pump(backend_rx, client_tx, None);
    try_zip(upload, download).await?;
    Ok(())
}

fn main() -> Result<()> {
    let server: TcpServer = parameters()?;
    IS_ABRUPT.store(server.is_abrupt, Ordering::Relaxed);
    let address = server.address;
    let profile = Profile::Matched;

    match server.runtime {
        Runtime::Arctic => profile.arctic().build()?.block_on(async {
            let listener = arctic_rt::io::TcpListener::bind(address, ARCTIC_BACKLOG).await?;

            serve(
                async || Ok(listener.accept().await?.0),
                |stream| {
                    let task = route(
                        stream,
                        server,
                        async |addr| Ok(arctic_rt::io::TcpStream::connect(addr).await?),
                        async |stream| {
                            stream
                                .as_socket()
                                .set_option(libc::IPPROTO_TCP, libc::TCP_NODELAY, 1, 0)
                                .await?;
                            Ok((stream.fd().clone(), stream.fd().clone()))
                        },
                        arctic_pump,
                    );

                    drop(arctic_rt::spawn(connection(task))?);
                    Ok(())
                },
            )
            .await
        })?,
        Runtime::Tokio => {
            let rt = profile.tokio().enable_io().build()?;

            LocalSet::new().block_on(&rt, async {
                let listener = tokio::net::TcpListener::bind(address).await?;

                serve(
                    async || Ok(listener.accept().await?.0),
                    |stream| {
                        let task = route(
                            stream,
                            server,
                            async |addr| Ok(tokio::net::TcpStream::connect(addr).await?),
                            async |stream| {
                                stream.set_nodelay(true)?;
                                Ok(stream.into_split())
                            },
                            tokio_pump,
                        );

                        drop(tokio::task::spawn_local(connection(task)));
                        Ok(())
                    },
                )
                .await
            })
        }
        Runtime::TokioUring => profile.tokio_uring().start(async {
            let listener = tokio_uring::net::TcpListener::bind(address)?;

            serve(
                async || Ok(listener.accept().await?.0),
                |stream| {
                    let task = route(
                        stream,
                        server,
                        async |addr| Ok(tokio_uring::net::TcpStream::connect(addr).await?),
                        async |stream| {
                            stream.set_nodelay(true)?;
                            let stream = Rc::new(stream);
                            Ok((Rc::clone(&stream), stream))
                        },
                        uring_pump,
                    );

                    drop(tokio_uring::spawn(connection(task)));
                    Ok(())
                },
            )
            .await
        }),
        Runtime::Monoio => profile.monoio().build()?.block_on(async {
            let listener = monoio::net::TcpListener::bind(address)?;

            serve(
                async || Ok(listener.accept().await?.0),
                |stream| {
                    let task = route(
                        stream,
                        server,
                        async |addr| Ok(monoio::net::TcpStream::connect_addr(addr).await?),
                        async |stream| {
                            stream.set_nodelay(true)?;
                            Ok(stream.into_split())
                        },
                        monoio_pump,
                    );

                    drop(monoio::spawn(connection(task)));
                    Ok(())
                },
            )
            .await
        }),
        Runtime::Glommio => {
            let executor = profile.glommio().make().map_err(|e| anyhow!("{e}"))?;

            executor.run(async {
                let listener =
                    glommio::net::TcpListener::bind(address).map_err(|e| anyhow!("{e}"))?;

                serve(
                    async || listener.accept().await.map_err(|e| anyhow!("{e}")),
                    |stream| {
                        let task = route(
                            stream,
                            server,
                            async |addr| {
                                glommio::net::TcpStream::connect(addr)
                                    .await
                                    .map_err(|e| anyhow!("{e}"))
                            },
                            async |stream| {
                                stream.set_nodelay(true).map_err(|e| anyhow!("{e}"))?;
                                Ok(stream.split())
                            },
                            futures_pump,
                        );

                        glommio::spawn_local(connection(task)).detach();
                        Ok(())
                    },
                )
                .await
            })
        }
        Runtime::Compio => profile.compio().block_on(async {
            let listener = compio::net::TcpListener::bind(address).await?;

            serve(
                async || Ok(listener.accept().await?.0),
                |stream| {
                    let task = route(
                        stream,
                        server,
                        async |addr| Ok(compio::net::TcpStream::connect(addr).await?),
                        async |stream| {
                            stream.set_nodelay(true)?;
                            Ok(stream.into_split())
                        },
                        compio_pump,
                    );

                    compio::runtime::spawn(connection(task)).detach();
                    Ok(())
                },
            )
            .await
        }),
        Runtime::Smol => {
            let executor = LocalExecutor::new();

            smol::block_on(executor.run(async {
                let listener = smol::net::TcpListener::bind(address).await?;

                serve(
                    async || Ok(listener.accept().await?.0),
                    |stream| {
                        let task = route(
                            stream,
                            server,
                            async |addr| Ok(smol::net::TcpStream::connect(addr).await?),
                            async |stream| {
                                stream.set_nodelay(true)?;
                                Ok((stream.clone(), stream))
                            },
                            futures_pump,
                        );

                        executor.spawn(connection(task)).detach();
                        Ok(())
                    },
                )
                .await
            }))
        }
    }
}

async fn transfer(
    half_close: Option<HalfClose>,
    mut read: impl AsyncFnMut(Vec<u8>) -> Result<(usize, Vec<u8>)>,
    mut write: impl AsyncFnMut(Vec<u8>, usize) -> Result<Vec<u8>>,
) -> Result<()> {
    let mut buffer = vec![0; BUFFER_SIZE];
    let mut pending = half_close.map(PendingRequest::new);

    loop {
        let (received, returned) = read(buffer).await?;
        buffer = returned;

        if received == 0 {
            break;
        }

        if let Some(request) = &mut pending {
            request.consume(&buffer[..received])?;
        } else {
            buffer = write(buffer, received).await?;
        }
    }

    // Receiving the expected byte count is not enough. Only EOF permits a response.
    if let (Some(spec), Some(request)) = (half_close, pending) {
        let tag = request.finish()?;
        buffer.clear();
        buffer.resize(BUFFER_SIZE, tag);
        let mut remaining = spec.response_bytes;

        while remaining > 0 {
            let n = remaining.min(BUFFER_SIZE);
            buffer = write(buffer, n).await?;
            remaining -= n;
        }
    }

    Ok(())
}

async fn futures_pump(
    mut stream: impl AsyncRead + Unpin,
    mut writer: impl AsyncWrite + Unpin,
    half_close: Option<HalfClose>,
) -> Result<()> {
    transfer(
        half_close,
        async |mut buffer| {
            let count = stream.read(&mut buffer).await?;
            Ok((count, buffer))
        },
        async |buffer, n| {
            writer.write_all(&buffer[..n]).await?;
            Ok(buffer)
        },
    )
    .await?;

    writer.close().await?;
    Ok(())
}

async fn tokio_pump(
    mut stream: tokio::net::tcp::OwnedReadHalf,
    mut writer: tokio::net::tcp::OwnedWriteHalf,
    half_close: Option<HalfClose>,
) -> Result<()> {
    use tokio::io::{AsyncReadExt, AsyncWriteExt};

    transfer(
        half_close,
        async |mut buffer| {
            let count = stream.read(&mut buffer).await?;
            Ok((count, buffer))
        },
        async |buffer, n| {
            writer.write_all(&buffer[..n]).await?;
            Ok(buffer)
        },
    )
    .await?;

    writer.shutdown().await?;
    Ok(())
}

async fn uring_pump(
    stream: Rc<tokio_uring::net::TcpStream>,
    writer: Rc<tokio_uring::net::TcpStream>,
    half_close: Option<HalfClose>,
) -> Result<()> {
    use tokio_uring::buf::BoundedBuf;

    transfer(
        half_close,
        async |buffer| {
            let (result, returned) = stream.read(buffer).await;
            Ok((result?, returned))
        },
        async |buffer, n| {
            let (result, sent) = writer.write_all(buffer.slice(..n)).await;
            result?;
            Ok(sent.into_inner())
        },
    )
    .await?;

    writer.shutdown(Shutdown::Write)?;
    Ok(())
}

async fn monoio_pump(
    mut stream: impl AsyncReadRent,
    mut writer: impl AsyncWriteRent,
    half_close: Option<HalfClose>,
) -> Result<()> {
    use monoio::buf::IoBuf;
    use monoio::io::AsyncWriteRentExt;

    transfer(
        half_close,
        async |buffer| {
            let (result, returned) = stream.read(buffer).await;
            Ok((result?, returned))
        },
        async |buffer, n| {
            let (result, sent) = writer.write_all(buffer.slice(..n)).await;
            result?;
            Ok(sent.into_inner())
        },
    )
    .await?;

    writer.shutdown().await?;
    Ok(())
}

async fn compio_pump(
    mut stream: compio::net::TcpStream,
    mut writer: compio::net::TcpStream,
    half_close: Option<HalfClose>,
) -> Result<()> {
    use compio::BufResult;
    use compio::buf::{IntoInner, IoBuf};
    use compio::io::{AsyncRead, AsyncWrite, AsyncWriteExt};

    transfer(
        half_close,
        async |mut buffer| {
            buffer.clear();
            let BufResult(result, returned) = stream.read(buffer).await;
            Ok((result?, returned))
        },
        async |buffer, n| {
            let BufResult(result, sent) = writer.write_all(buffer.slice(..n)).await;
            result?;
            Ok(sent.into_inner())
        },
    )
    .await?;

    writer.shutdown().await?;
    Ok(())
}

async fn arctic_pump(
    stream: SharedFd,
    writer: SharedFd,
    half_close: Option<HalfClose>,
) -> Result<()> {
    use arctic_rt::buffer::SliceTrait;

    transfer(
        half_close,
        async |buffer| {
            let (result, returned) = Op::recv(&stream, buffer, 0).await?;
            Ok((result?, returned))
        },
        async |buffer, n| {
            let mut remaining = buffer.slice(..n)?;

            while !remaining.is_empty() {
                let (result, returned) = Op::send(&writer, remaining, libc::MSG_NOSIGNAL).await?;
                let sent = result?;

                if sent == 0 {
                    return Err(io::Error::from(io::ErrorKind::WriteZero).into());
                }

                remaining = returned.slice(sent..)?;
            }

            Ok(remaining.into_inner())
        },
    )
    .await?;

    Op::shutdown(&writer, libc::SHUT_WR).await??;
    Ok(())
}

////////////////////////////////////////////////////////////////////////////////

#[cfg(test)]
mod tests {
    use std::cell::Cell;

    use anyhow::Result;
    use net_benches::HalfClose;

    use super::{BUFFER_SIZE, transfer};

    #[test]
    fn response_waits_for_eof_after_the_entire_request() -> Result<()> {
        let spec = HalfClose {
            request_bytes: 5,
            response_bytes: BUFFER_SIZE + 1,
        };

        let mut reads = [2, 3, 0].into_iter();
        let has_eof = Cell::new(false);
        let mut writes = Vec::new();

        smol::block_on(transfer(
            Some(spec),
            async |mut buffer| {
                let n = reads.next().expect("no reads after EOF");
                buffer[..n].fill(0x55);
                has_eof.set(n == 0);
                Ok((n, buffer))
            },
            async |buffer, n| {
                assert!(has_eof.get(), "response started before FIN");
                assert!(buffer[..n].iter().all(|&b| b == 0xaa));
                writes.push(n);
                Ok(buffer)
            },
        ))?;

        assert_eq!(writes, [BUFFER_SIZE, 1]);
        Ok(())
    }
}
