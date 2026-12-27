#[path = "../../../benches/support/profile.rs"]
mod profile;

use std::io::{self, Read, Write};
use std::net::{Shutdown, SocketAddr};
use std::process;
use std::rc::Rc;
use std::sync::atomic::{AtomicU64, Ordering};
use std::thread::Builder;

use anyhow::{Result, anyhow};

use arctic_rt::io::SharedFd;
use arctic_rt::io::traits::{Device, SocketDevice};
use arctic_rt::op::Op;
use monoio::io::{AsyncReadRent, AsyncWriteRent, Splitable};
use net_benches::{Runtime, TcpServer, parameters};
use serde_json::json;
use smol::LocalExecutor;
use smol::future::try_zip;
use smol::io::{AsyncRead, AsyncReadExt, AsyncWrite, AsyncWriteExt};
use tokio::task::LocalSet;

use crate::profile::Profile;

const BUFFER_SIZE: usize = 16 * 1024;
static ACCEPTED: AtomicU64 = AtomicU64::new(0);

fn ready() -> io::Result<()> {
    // SSH disconnects stop the server even if the orchestrator crashes.
    Builder::new().spawn(|| {
        let _ = io::stdin().read(&mut [0]);
        let report = json!({"accepted": ACCEPTED.load(Ordering::Relaxed)});
        let _ = writeln!(io::stdout(), "{report}");
        process::exit(0);
    })?;

    writeln!(io::stdout(), "READY")?;
    io::stdout().flush()
}

async fn connection(future: impl Future<Output = Result<()>>) {
    if let Err(error) = future.await {
        eprintln!("connection failed: {error:#}");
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
    upstream: Option<SocketAddr>,
    connect: impl AsyncFnOnce(SocketAddr) -> Result<S>,
    split: impl AsyncFn(S) -> Result<(R, W)>,
    pump: impl AsyncFn(R, W) -> Result<()>,
) -> Result<()> {
    let (client_rx, client_tx) = split(client).await?;

    let Some(address) = upstream else {
        return pump(client_rx, client_tx).await;
    };

    let (backend_rx, backend_tx) = split(connect(address).await?).await?;
    let upload = pump(client_rx, backend_tx);
    let download = pump(backend_rx, client_tx);
    try_zip(upload, download).await?;
    Ok(())
}

fn main() -> Result<()> {
    let TcpServer {
        address,
        runtime,
        upstream,
    } = parameters()?;
    let profile = Profile::Matched;

    match runtime {
        Runtime::Arctic => profile.arctic().build()?.block_on(async {
            let listener = arctic_rt::io::TcpListener::bind(address, 1024).await?;

            serve(
                async || Ok(listener.accept().await?.0),
                |stream| {
                    let task = route(
                        stream,
                        upstream,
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
                            upstream,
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
                        upstream,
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
                        upstream,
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
                            upstream,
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
                        upstream,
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
                            upstream,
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

async fn futures_pump(
    mut stream: impl AsyncRead + Unpin,
    mut writer: impl AsyncWrite + Unpin,
) -> Result<()> {
    let mut buffer = vec![0; BUFFER_SIZE];

    loop {
        let received = stream.read(&mut buffer).await?;

        if received == 0 {
            writer.close().await?;
            return Ok(());
        }

        writer.write_all(&buffer[..received]).await?;
    }
}

async fn tokio_pump(
    mut stream: tokio::net::tcp::OwnedReadHalf,
    mut writer: tokio::net::tcp::OwnedWriteHalf,
) -> Result<()> {
    use tokio::io::{AsyncReadExt, AsyncWriteExt};

    let mut buffer = vec![0; BUFFER_SIZE];

    loop {
        let received = stream.read(&mut buffer).await?;

        if received == 0 {
            writer.shutdown().await?;
            return Ok(());
        }

        writer.write_all(&buffer[..received]).await?;
    }
}

async fn uring_pump(
    stream: Rc<tokio_uring::net::TcpStream>,
    writer: Rc<tokio_uring::net::TcpStream>,
) -> Result<()> {
    use tokio_uring::buf::BoundedBuf;

    let mut buffer = vec![0; BUFFER_SIZE];

    loop {
        let (result, returned) = stream.read(buffer).await;
        let received = result?;

        if received == 0 {
            writer.shutdown(Shutdown::Write)?;
            return Ok(());
        }

        let (result, sent) = writer.write_all(returned.slice(..received)).await;
        result?;
        buffer = sent.into_inner();
    }
}

async fn monoio_pump(
    mut stream: impl AsyncReadRent,
    mut writer: impl AsyncWriteRent,
) -> Result<()> {
    use monoio::buf::IoBuf;
    use monoio::io::AsyncWriteRentExt;

    let mut buffer = vec![0; BUFFER_SIZE];

    loop {
        let (result, returned) = stream.read(buffer).await;
        let received = result?;

        if received == 0 {
            writer.shutdown().await?;
            return Ok(());
        }

        let (result, sent) = writer.write_all(returned.slice(..received)).await;
        result?;
        buffer = sent.into_inner();
    }
}

async fn compio_pump(
    mut stream: compio::net::TcpStream,
    mut writer: compio::net::TcpStream,
) -> Result<()> {
    use compio::BufResult;
    use compio::buf::{IntoInner, IoBuf};
    use compio::io::{AsyncRead, AsyncWrite, AsyncWriteExt};

    let mut buffer = Vec::with_capacity(BUFFER_SIZE);

    loop {
        buffer.clear();
        let BufResult(result, returned) = stream.read(buffer).await;
        let received = result?;

        if received == 0 {
            writer.shutdown().await?;
            return Ok(());
        }

        let BufResult(result, sent) = writer.write_all(returned.slice(..received)).await;
        result?;
        buffer = sent.into_inner();
    }
}

async fn arctic_pump(stream: SharedFd, writer: SharedFd) -> Result<()> {
    use arctic_rt::buffer::SliceTrait;
    let mut buffer = vec![0; BUFFER_SIZE];

    loop {
        let (result, returned) = Op::recv(&stream, buffer, 0).await?;
        let received = result?;

        if received == 0 {
            Op::shutdown(&writer, libc::SHUT_WR).await??;
            return Ok(());
        }

        let mut remaining = returned.slice(..received)?;

        while !remaining.is_empty() {
            let (result, returned) = Op::send(&writer, remaining, libc::MSG_NOSIGNAL).await?;
            let sent = result?;

            if sent == 0 {
                return Err(io::Error::from(io::ErrorKind::WriteZero).into());
            }

            remaining = returned.slice(sent..)?;
        }

        buffer = remaining.into_inner();
    }
}
