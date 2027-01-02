use std::net::Shutdown;
use std::rc::Rc;

use anyhow::{Result, ensure};
use arctic_rt_bench_support::runtimes::{tokio, tokio_uring};
use common::proto::{TcpServer, UdpFlow, UdpServer, WorkerReport};
use tokio_uring::net::TcpListener;

use crate::echo::{SQ_ENTRIES, connection, route, serve, transfer};
use crate::flow::{self, Stream};
use crate::udp;

#[derive(Debug)]
pub struct Server;

fn block_on(task: impl Future<Output = Result<WorkerReport>>) -> Result<WorkerReport> {
    tokio_uring::builder()
        .entries(SQ_ENTRIES)
        .uring_builder(&tokio_uring::uring_builder())
        .start(task)
}

impl crate::Server for Server {
    fn tcp_echo(server: TcpServer) -> Result<WorkerReport> {
        let address = server.address;

        block_on(async {
            let listener = TcpListener::bind(address)?;

            serve(
                server,
                async || Ok(listener.accept().await?.0),
                |stream, resets| {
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

                    drop(tokio_uring::spawn(connection(
                        task,
                        resets,
                        server.is_abrupt,
                    )));

                    Ok(())
                },
            )
            .await
        })
    }

    fn udp_echo(server: UdpServer) -> Result<WorkerReport> {
        let address = server.address;
        let size = server.payload_bytes;
        let buffer = vec![0u8; size];

        block_on(async {
            let socket = tokio_uring::net::UdpSocket::bind(address).await?;

            udp::serve(buffer, size, async |buf| {
                let (result, buf) = socket.recv_from(buf).await;
                let (n, peer) = result?;
                ensure!(n == size, "unexpected UDP payload size");
                let (sent, buf) = socket.send_to(buf, peer).await;
                Ok((sent?, buf))
            })
            .await
        })
    }

    fn udp_flow(flow: UdpFlow) -> Result<WorkerReport> {
        block_on(async {
            flow::run(flow, async |flow: UdpFlow, stream: Stream| {
                let socket = tokio_uring::net::UdpSocket::bind(flow.local).await?;
                socket.connect(flow.peer).await?;

                let task = stream.run(
                    async move |buf| {
                        let (result, buf) = if flow.is_sender {
                            socket.send(buf).await
                        } else {
                            socket.read(buf).await
                        };

                        Ok((result?, buf))
                    },
                    async |delay| {
                        tokio::time::sleep(delay).await;
                        Ok(())
                    },
                );

                drop(tokio_uring::spawn(task));
                Ok(())
            })
            .await
        })
    }
}

async fn uring_pump(
    stream: Rc<tokio_uring::net::TcpStream>,
    writer: Rc<tokio_uring::net::TcpStream>,
    server: TcpServer,
) -> Result<()> {
    use tokio_uring::buf::BoundedBuf;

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

    writer.shutdown(Shutdown::Write)?;
    Ok(())
}
