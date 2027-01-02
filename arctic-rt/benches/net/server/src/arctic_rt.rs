mod multishot;
mod tcp_buffer;
mod tcp_send;

pub use multishot::run as multishot;
pub use tcp_buffer::run as tcp_buffer;
pub use tcp_send::run as tcp_send;

use std::io;

use anyhow::{Result, ensure};
use arctic_rt::io::msg::MsgHdr;
use arctic_rt::io::traits::{Device, SocketDevice};
use arctic_rt::io::{SharedFd, TcpListener};
use arctic_rt::op::Op;
use arctic_rt::{Builder, IoUringOptions};
use common::proto::{TcpServer, UdpFlow, UdpServer, WorkerReport};

use crate::echo::{EVENT_INTERVAL, SQ_ENTRIES, connection, route, serve, transfer};
use crate::flow::{self, Stream};
use crate::udp;

#[derive(Debug)]
pub struct Server;

fn builder() -> Result<Builder> {
    Ok(Builder::new()
        .wake_batch_size(EVENT_INTERVAL)
        .io_uring(IoUringOptions {
            buffer_entries: SQ_ENTRIES.try_into()?,
            cqsize: None,
            sqpoll: None,
            submit_all: false,
            coop_taskrun: false,
            taskrun_flag: false,
            defer_taskrun: false,
            single_issuer: false,
        }))
}

fn block_on(task: impl Future<Output = Result<WorkerReport>>) -> Result<WorkerReport> {
    builder()?.build()?.block_on(task)?
}

impl crate::Server for Server {
    fn tcp_echo(server: TcpServer) -> Result<WorkerReport> {
        let address = server.address;

        block_on(async {
            let listener = TcpListener::bind(address, 1024).await?;

            serve(
                server,
                async || Ok(listener.accept().await?.0),
                |stream, resets| {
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

                    drop(arctic_rt::spawn(connection(
                        task,
                        resets,
                        server.is_abrupt,
                    ))?);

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
            let socket = arctic_rt::io::UdpSocket::bind(address).await?;
            let mut msg = MsgHdr::new();
            msg.add_buffer(buffer);

            udp::serve(msg, size, async |mut msg| {
                // The received sender address becomes the destination of the same message.
                msg.prepare_recv_addr();
                let (received, msg) = socket.recvmsg(msg, libc::MSG_TRUNC as u32).await?;
                ensure!(received? == size, "unexpected UDP payload size");
                let (sent, msg) = socket.send_msg(msg, 0, 0).await?;
                Ok((sent?, msg))
            })
            .await
        })
    }

    fn udp_flow(flow: UdpFlow) -> Result<WorkerReport> {
        block_on(async {
            flow::run(flow, async |flow: UdpFlow, stream: Stream| {
                let socket = arctic_rt::io::UdpSocket::bind(flow.local).await?;
                socket.connect(flow.peer).await?;

                let task = stream.run(
                    async move |buf| {
                        let (result, buf) = if flow.is_sender {
                            socket.send(buf).await?
                        } else {
                            socket.recv(buf).await?
                        };

                        Ok((result?, buf))
                    },
                    async |delay| {
                        arctic_rt::time::Timer::until(std::time::Instant::now() + delay)?.await?;
                        Ok(())
                    },
                );

                drop(arctic_rt::spawn(task)?);
                Ok(())
            })
            .await
        })
    }
}

async fn arctic_pump(stream: SharedFd, writer: SharedFd, server: TcpServer) -> Result<()> {
    use arctic_rt::buffer::SliceTrait;

    transfer(
        server.buffer_bytes,
        server.half_close,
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
