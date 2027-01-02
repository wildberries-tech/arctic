use anyhow::{Result, ensure};
use arctic_rt_bench_support::runtimes::tokio;
use common::proto::{TcpServer, UdpFlow, UdpServer, WorkerReport};
use tokio::net::TcpListener;
use tokio::runtime::Builder;
use tokio::task::{LocalSet, spawn_local};

use crate::echo::{EVENT_INTERVAL, connection, route, serve, transfer};
use crate::flow::{self, Stream};
use crate::udp;

#[derive(Debug)]
pub struct Server;

fn block_on(
    task: impl Future<Output = Result<WorkerReport>>,
    timers: bool,
) -> Result<WorkerReport> {
    let mut builder = Builder::new_current_thread();
    builder.event_interval(EVENT_INTERVAL as u32).enable_io();

    if timers {
        builder.enable_time();
    }

    LocalSet::new().block_on(&builder.build()?, task)
}

impl crate::Server for Server {
    fn tcp_echo(server: TcpServer) -> Result<WorkerReport> {
        let address = server.address;

        block_on(
            async {
                let listener = TcpListener::bind(address).await?;

                serve(
                    server,
                    async || Ok(listener.accept().await?.0),
                    |stream, resets| {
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

                        drop(spawn_local(connection(task, resets, server.is_abrupt)));
                        Ok(())
                    },
                )
                .await
            },
            false,
        )
    }

    fn udp_echo(server: UdpServer) -> Result<WorkerReport> {
        let address = server.address;
        let size = server.payload_bytes;
        let buffer = vec![0u8; size];

        block_on(
            async {
                let socket = tokio::net::UdpSocket::bind(address).await?;

                udp::serve(buffer, size, async |mut buf| {
                    let (n, peer) = socket.recv_from(&mut buf).await?;
                    ensure!(n == size, "unexpected UDP payload size");
                    Ok((socket.send_to(&buf, peer).await?, buf))
                })
                .await
            },
            false,
        )
    }

    fn udp_flow(flow: UdpFlow) -> Result<WorkerReport> {
        block_on(
            async {
                flow::run(flow, async |flow: UdpFlow, stream: Stream| {
                    let socket = tokio::net::UdpSocket::bind(flow.local).await?;
                    socket.connect(flow.peer).await?;

                    let task = stream.run(
                        async move |mut buf| {
                            let n = if flow.is_sender {
                                socket.send(&buf).await?
                            } else {
                                socket.recv(&mut buf).await?
                            };

                            Ok((n, buf))
                        },
                        async |delay| {
                            tokio::time::sleep(delay).await;
                            Ok(())
                        },
                    );

                    drop(spawn_local(task));
                    Ok(())
                })
                .await
            },
            true,
        )
    }
}

async fn tokio_pump(
    mut stream: tokio::net::tcp::OwnedReadHalf,
    mut writer: tokio::net::tcp::OwnedWriteHalf,
    server: TcpServer,
) -> Result<()> {
    use tokio::io::{AsyncReadExt, AsyncWriteExt};

    transfer(
        server.buffer_bytes,
        server.half_close,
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
