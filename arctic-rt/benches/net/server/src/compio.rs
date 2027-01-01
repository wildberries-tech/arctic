use anyhow::{Result, ensure};
use arctic_rt_bench_support::runtimes::compio;
use common::proto::{TcpServer, UdpFlow, UdpServer, WorkerReport};
use compio::BufResult;
use compio::driver::{DriverType, ProactorBuilder};
use compio::net::TcpListener;
use compio::runtime::RuntimeBuilder;

use crate::echo::{EVENT_INTERVAL, SQ_ENTRIES, connection, route, serve, transfer};
use crate::flow::{self, Stream};
use crate::udp;

#[derive(Debug)]
pub struct Server;

fn block_on(task: impl Future<Output = Result<WorkerReport>>) -> Result<WorkerReport> {
    let mut driver = ProactorBuilder::new();

    driver
        .driver_type(DriverType::IoUring)
        .capacity(SQ_ENTRIES)
        .single_issuer(false)
        .coop_taskrun(false)
        .taskrun_flag(false)
        .defer_taskrun(false);

    let rt = RuntimeBuilder::new()
        .event_interval(EVENT_INTERVAL)
        .with_proactor(driver)
        .build()?;

    ensure!(
        rt.driver_type() == DriverType::IoUring,
        "Compio must not fall back to polling"
    );

    rt.block_on(task)
}

impl crate::Server for Server {
    fn tcp_echo(server: TcpServer) -> Result<WorkerReport> {
        let address = server.address;

        block_on(async {
            let listener = TcpListener::bind(address).await?;

            serve(
                server,
                async || Ok(listener.accept().await?.0),
                |stream, resets| {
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

                    compio::runtime::spawn(connection(task, resets, server.is_abrupt)).detach();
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
            let socket = compio::net::UdpSocket::bind(address).await?;

            udp::serve(buffer, size, async |mut buf| {
                buf.clear();
                let BufResult(result, buf) = socket.recv_from(buf).await;
                let (n, peer) = result?;
                ensure!(n == size, "unexpected UDP payload size");
                let BufResult(sent, buf) = socket.send_to(buf, peer).await;
                Ok((sent?, buf))
            })
            .await
        })
    }

    fn udp_flow(flow: UdpFlow) -> Result<WorkerReport> {
        block_on(async {
            flow::run(flow, async |flow: UdpFlow, stream: Stream| {
                let socket = compio::net::UdpSocket::bind(flow.local).await?;
                socket.connect(flow.peer).await?;

                let task = stream.run(
                    async move |mut buf| {
                        let BufResult(result, buf) = if flow.is_sender {
                            socket.send(buf).await
                        } else {
                            buf.clear();
                            socket.recv(buf).await
                        };

                        Ok((result?, buf))
                    },
                    async |delay| {
                        compio::time::sleep(delay).await;
                        Ok(())
                    },
                );

                compio::runtime::spawn(task).detach();
                Ok(())
            })
            .await
        })
    }
}

async fn compio_pump(
    mut stream: compio::net::TcpStream,
    mut writer: compio::net::TcpStream,
    server: TcpServer,
) -> Result<()> {
    use compio::buf::{IntoInner, IoBuf};
    use compio::io::{AsyncRead, AsyncWrite, AsyncWriteExt};

    transfer(
        server.buffer_bytes,
        server.half_close,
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
