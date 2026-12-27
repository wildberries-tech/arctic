#[path = "../../../benches/support/profile.rs"]
mod profile;

use std::io::{self, Read, Write};
use std::process;
use std::sync::atomic::{AtomicU64, Ordering};
use std::thread::Builder;

use anyhow::{Result, anyhow};

use arctic_rt::io::traits::{Device, SocketDevice};
use arctic_rt::op::Op;
use net_benches::{EchoServer, Runtime, parameters};
use serde_json::json;
use smol::LocalExecutor;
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
        eprintln!("echo failed: {error:#}");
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

fn main() -> Result<()> {
    let EchoServer { address, runtime } = parameters()?;
    let profile = Profile::Matched;

    match runtime {
        Runtime::Arctic => profile.arctic().build()?.block_on(async {
            let listener = arctic_rt::io::TcpListener::bind(address, 1024).await?;

            serve(
                async || Ok(listener.accept().await?.0),
                |stream| {
                    drop(arctic_rt::spawn(connection(arctic_echo(stream)))?);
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
                        stream.set_nodelay(true)?;
                        drop(tokio::task::spawn_local(connection(tokio_echo(stream))));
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
                    stream.set_nodelay(true)?;
                    drop(tokio_uring::spawn(connection(uring_echo(stream))));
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
                    stream.set_nodelay(true)?;
                    drop(monoio::spawn(connection(monoio_echo(stream))));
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
                        stream.set_nodelay(true).map_err(|e| anyhow!("{e}"))?;
                        glommio::spawn_local(connection(futures_echo(stream))).detach();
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
                    stream.set_nodelay(true)?;
                    compio::runtime::spawn(connection(compio_echo(stream))).detach();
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
                        stream.set_nodelay(true)?;
                        executor.spawn(connection(futures_echo(stream))).detach();
                        Ok(())
                    },
                )
                .await
            }))
        }
    }
}

async fn futures_echo(mut stream: impl AsyncRead + AsyncWrite + Unpin) -> Result<()> {
    let mut buffer = vec![0; BUFFER_SIZE];

    loop {
        let received = stream.read(&mut buffer).await?;

        if received == 0 {
            return Ok(());
        }

        stream.write_all(&buffer[..received]).await?;
    }
}

async fn tokio_echo(mut stream: tokio::net::TcpStream) -> Result<()> {
    use tokio::io::{AsyncReadExt, AsyncWriteExt};

    let mut buffer = vec![0; BUFFER_SIZE];

    loop {
        let received = stream.read(&mut buffer).await?;

        if received == 0 {
            return Ok(());
        }

        stream.write_all(&buffer[..received]).await?;
    }
}

async fn uring_echo(stream: tokio_uring::net::TcpStream) -> Result<()> {
    use tokio_uring::buf::BoundedBuf;

    let mut buffer = vec![0; BUFFER_SIZE];

    loop {
        let (result, returned) = stream.read(buffer).await;
        let received = result?;

        if received == 0 {
            return Ok(());
        }

        let (result, sent) = stream.write_all(returned.slice(..received)).await;
        result?;
        buffer = sent.into_inner();
    }
}

async fn monoio_echo(mut stream: monoio::net::TcpStream) -> Result<()> {
    use monoio::buf::IoBuf;
    use monoio::io::{AsyncReadRent, AsyncWriteRentExt};

    let mut buffer = vec![0; BUFFER_SIZE];

    loop {
        let (result, returned) = stream.read(buffer).await;
        let received = result?;

        if received == 0 {
            return Ok(());
        }

        let (result, sent) = stream.write_all(returned.slice(..received)).await;
        result?;
        buffer = sent.into_inner();
    }
}

async fn compio_echo(mut stream: compio::net::TcpStream) -> Result<()> {
    use compio::BufResult;
    use compio::buf::{IntoInner, IoBuf};
    use compio::io::{AsyncRead, AsyncWriteExt};

    let mut buffer = Vec::with_capacity(BUFFER_SIZE);

    loop {
        buffer.clear();
        let BufResult(result, returned) = stream.read(buffer).await;
        let received = result?;

        if received == 0 {
            return Ok(());
        }

        let BufResult(result, sent) = stream.write_all(returned.slice(..received)).await;
        result?;
        buffer = sent.into_inner();
    }
}

async fn arctic_echo(stream: arctic_rt::io::TcpStream) -> Result<()> {
    use arctic_rt::buffer::SliceTrait;
    stream
        .as_socket()
        .set_option(libc::IPPROTO_TCP, libc::TCP_NODELAY, 1, 0)
        .await?;
    let mut buffer = vec![0; BUFFER_SIZE];

    loop {
        let (result, returned) = Op::recv(stream.fd(), buffer, 0).await?;
        let received = result?;

        if received == 0 {
            return Ok(());
        }

        let mut remaining = returned.slice(..received)?;

        while !remaining.is_empty() {
            let (result, returned) = Op::send(stream.fd(), remaining, libc::MSG_NOSIGNAL).await?;
            let sent = result?;

            if sent == 0 {
                return Err(io::Error::from(io::ErrorKind::WriteZero).into());
            }

            remaining = returned.slice(sent..)?;
        }

        buffer = remaining.into_inner();
    }
}
