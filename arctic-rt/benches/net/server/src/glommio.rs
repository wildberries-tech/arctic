use anyhow::{Result, anyhow, ensure};
use arctic_rt_bench_support::runtimes::glommio;
use common::proto::{TcpServer, UdpFlow, UdpServer, WorkerReport};
use glommio::LocalExecutorBuilder;
use glommio::net::TcpListener;

use crate::echo::{SQ_ENTRIES, connection, futures_pump, route, serve};
use crate::flow::{self, Stream};
use crate::udp;

#[derive(Debug)]
pub struct Server;

fn block_on(task: impl Future<Output = Result<WorkerReport>>) -> Result<WorkerReport> {
    let executor = LocalExecutorBuilder::default()
        .ring_depth(SQ_ENTRIES as usize)
        .make()
        .map_err(|e| anyhow!("{e}"))?;

    executor.run(task)
}

impl crate::Server for Server {
    fn tcp_echo(server: TcpServer) -> Result<WorkerReport> {
        let address = server.address;

        block_on(async {
            let listener = TcpListener::bind(address).map_err(|e| anyhow!("{e}"))?;

            serve(
                server,
                async || listener.accept().await.map_err(|e| anyhow!("{e}")),
                |stream, resets| {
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

                    glommio::spawn_local(connection(task, resets, server.is_abrupt)).detach();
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
            let socket = glommio::net::UdpSocket::bind(address).map_err(|e| anyhow!("{e}"))?;

            udp::serve(buffer, size, async |mut buf| {
                let (n, peer) = socket
                    .recv_from(&mut buf)
                    .await
                    .map_err(|e| anyhow!("{e}"))?;

                ensure!(n == size, "unexpected UDP payload size");

                let sent = socket
                    .send_to(&buf, peer)
                    .await
                    .map_err(|e| anyhow!("{e}"))?;

                Ok((sent, buf))
            })
            .await
        })
    }

    fn udp_flow(flow: UdpFlow) -> Result<WorkerReport> {
        block_on(async {
            flow::run(flow, async |flow: UdpFlow, stream: Stream| {
                let socket =
                    glommio::net::UdpSocket::bind(flow.local).map_err(|e| anyhow!("{e}"))?;

                socket
                    .connect(flow.peer)
                    .await
                    .map_err(|e| anyhow!("{e}"))?;

                let task = stream.run(
                    async move |mut buf| {
                        let result = if flow.is_sender {
                            socket.send(&buf).await
                        } else {
                            socket.recv(&mut buf).await
                        };

                        Ok((result.map_err(|e| anyhow!("{e}"))?, buf))
                    },
                    async |delay| {
                        glommio::timer::Timer::new(delay).await;
                        Ok(())
                    },
                );

                glommio::spawn_local(task).detach();
                Ok(())
            })
            .await
        })
    }
}
