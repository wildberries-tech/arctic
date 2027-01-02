use anyhow::{Result, ensure};
use arctic_rt_bench_support::runtimes::smol;
use common::proto::{TcpServer, UdpFlow, UdpServer, WorkerReport};
use smol::LocalExecutor;
use smol::net::TcpListener;

use crate::echo::{connection, futures_pump, route, serve};
use crate::flow::{self, Stream};
use crate::udp;

#[derive(Debug)]
pub struct Server;

impl crate::Server for Server {
    fn tcp_echo(server: TcpServer) -> Result<WorkerReport> {
        let address = server.address;
        let executor = LocalExecutor::new();

        smol::block_on(executor.run(async {
            let listener = TcpListener::bind(address).await?;

            serve(
                server,
                async || Ok(listener.accept().await?.0),
                |stream, resets| {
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

                    executor
                        .spawn(connection(task, resets, server.is_abrupt))
                        .detach();

                    Ok(())
                },
            )
            .await
        }))
    }

    fn udp_echo(server: UdpServer) -> Result<WorkerReport> {
        let address = server.address;
        let size = server.payload_bytes;
        let buffer = vec![0u8; size];
        let executor = LocalExecutor::new();

        smol::block_on(executor.run(async {
            let socket = smol::net::UdpSocket::bind(address).await?;

            udp::serve(buffer, size, async |mut buf| {
                let (n, peer) = socket.recv_from(&mut buf).await?;
                ensure!(n == size, "unexpected UDP payload size");
                Ok((socket.send_to(&buf, peer).await?, buf))
            })
            .await
        }))
    }

    fn udp_flow(flow: UdpFlow) -> Result<WorkerReport> {
        let executor = LocalExecutor::new();

        smol::block_on(executor.run(async {
            flow::run(flow, async |flow: UdpFlow, stream: Stream| {
                let socket = smol::net::UdpSocket::bind(flow.local).await?;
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
                        smol::Timer::after(delay).await;
                        Ok(())
                    },
                );

                executor.spawn(task).detach();
                Ok(())
            })
            .await
        }))
    }
}
