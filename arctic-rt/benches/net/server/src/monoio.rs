use anyhow::{Result, ensure};
use arctic_rt_bench_support::runtimes::monoio;
use common::proto::{TcpServer, UdpFlow, UdpServer, WorkerReport};
use monoio::io::{AsyncReadRent, AsyncWriteRent, Splitable};
use monoio::net::TcpListener;

use crate::echo::{SQ_ENTRIES, connection, route, serve, transfer};
use crate::flow::{self, Stream};
use crate::udp;

#[derive(Debug)]
pub struct Server;

fn block_on(
    task: impl Future<Output = Result<WorkerReport>>,
    timers: bool,
) -> Result<WorkerReport> {
    let builder = monoio::RuntimeBuilder::<monoio::IoUringDriver>::new().with_entries(SQ_ENTRIES);

    if timers {
        builder.enable_timer().build()?.block_on(task)
    } else {
        builder.build()?.block_on(task)
    }
}

impl crate::Server for Server {
    fn tcp_echo(server: TcpServer) -> Result<WorkerReport> {
        let address = server.address;

        block_on(
            async {
                let listener = TcpListener::bind(address)?;

                serve(
                    server,
                    async || Ok(listener.accept().await?.0),
                    |stream, resets| {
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

                        drop(monoio::spawn(connection(task, resets, server.is_abrupt)));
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
                let socket = monoio::net::udp::UdpSocket::bind(address)?;

                udp::serve(buffer, size, async |buf| {
                    let (result, buf) = socket.recv_from(buf).await;
                    let (n, peer) = result?;
                    ensure!(n == size, "unexpected UDP payload size");
                    let (sent, buf) = socket.send_to(buf, peer).await;
                    Ok((sent?, buf))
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
                    let socket = monoio::net::udp::UdpSocket::bind(flow.local)?;
                    socket.connect(flow.peer).await?;

                    let task = stream.run(
                        async move |buf| {
                            let (result, buf) = if flow.is_sender {
                                socket.send(buf).await
                            } else {
                                socket.recv(buf).await
                            };

                            Ok((result?, buf))
                        },
                        async |delay| {
                            monoio::time::sleep(delay).await;
                            Ok(())
                        },
                    );

                    drop(monoio::spawn(task));
                    Ok(())
                })
                .await
            },
            true,
        )
    }
}

async fn monoio_pump(
    mut stream: impl AsyncReadRent,
    mut writer: impl AsyncWriteRent,
    server: TcpServer,
) -> Result<()> {
    use monoio::buf::IoBuf;
    use monoio::io::AsyncWriteRentExt;

    transfer(
        server.buffer_bytes,
        server.half_close,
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
