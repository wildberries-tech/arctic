#[path = "../../../benches/support/profile.rs"]
mod profile;

use anyhow::{Result, anyhow};
use compio::BufResult;
use net_benches::udp_flow::{Stream, run};
use net_benches::{Runtime, UdpFlow, UdpFlowServer, parameters};
use smol::LocalExecutor;
use tokio::task::LocalSet;

use crate::profile::Profile;

fn main() -> Result<()> {
    let UdpFlowServer { runtime, flow } = parameters()?;
    let profile = Profile::Matched;

    match runtime {
        Runtime::Arctic => profile.arctic().build()?.block_on(async {
            run(
                flow,
                Some(runtime),
                async |flow: UdpFlow, stream: Stream| {
                    let socket = arctic_rt::io::UdpSocket::bind(flow.local).await?;
                    socket.connect(flow.peer).await?;

                    let task = stream.run(async move |buf| {
                        let (result, buf) = if flow.is_sender {
                            socket.send(buf).await?
                        } else {
                            socket.recv(buf).await?
                        };

                        Ok((result?, buf))
                    });

                    drop(arctic_rt::spawn(task)?);
                    Ok(())
                },
            )
            .await
        })?,
        Runtime::Tokio => {
            LocalSet::new().block_on(&profile.tokio().enable_io().enable_time().build()?, async {
                run(
                    flow,
                    Some(runtime),
                    async |flow: UdpFlow, stream: Stream| {
                        let socket = tokio::net::UdpSocket::bind(flow.local).await?;
                        socket.connect(flow.peer).await?;

                        let task = stream.run(async move |mut buf| {
                            let n = if flow.is_sender {
                                socket.send(&buf).await?
                            } else {
                                socket.recv(&mut buf).await?
                            };

                            Ok((n, buf))
                        });
                        drop(tokio::task::spawn_local(task));
                        Ok(())
                    },
                )
                .await
            })
        }
        Runtime::TokioUring => profile.tokio_uring().start(async {
            run(
                flow,
                Some(runtime),
                async |flow: UdpFlow, stream: Stream| {
                    let socket = tokio_uring::net::UdpSocket::bind(flow.local).await?;
                    socket.connect(flow.peer).await?;

                    let task = stream.run(async move |buf| {
                        let (result, buf) = if flow.is_sender {
                            socket.send(buf).await
                        } else {
                            socket.read(buf).await
                        };

                        Ok((result?, buf))
                    });

                    drop(tokio_uring::spawn(task));
                    Ok(())
                },
            )
            .await
        }),
        Runtime::Monoio => profile.monoio().enable_timer().build()?.block_on(async {
            run(
                flow,
                Some(runtime),
                async |flow: UdpFlow, stream: Stream| {
                    let socket = monoio::net::udp::UdpSocket::bind(flow.local)?;
                    socket.connect(flow.peer).await?;

                    let task = stream.run(async move |buf| {
                        let (result, buf) = if flow.is_sender {
                            socket.send(buf).await
                        } else {
                            socket.recv(buf).await
                        };

                        Ok((result?, buf))
                    });

                    drop(monoio::spawn(task));
                    Ok(())
                },
            )
            .await
        }),
        Runtime::Glommio => {
            let executor = profile.glommio().make().map_err(|e| anyhow!("{e}"))?;

            executor.run(async {
                run(
                    flow,
                    Some(runtime),
                    async |flow: UdpFlow, stream: Stream| {
                        let socket = glommio::net::UdpSocket::bind(flow.local)
                            .map_err(|e| anyhow!("{e}"))?;

                        socket
                            .connect(flow.peer)
                            .await
                            .map_err(|e| anyhow!("{e}"))?;

                        let task = stream.run(async move |mut buf| {
                            let result = if flow.is_sender {
                                socket.send(&buf).await
                            } else {
                                socket.recv(&mut buf).await
                            };

                            Ok((result.map_err(|e| anyhow!("{e}"))?, buf))
                        });

                        glommio::spawn_local(task).detach();
                        Ok(())
                    },
                )
                .await
            })
        }
        Runtime::Compio => profile.compio().block_on(async {
            run(
                flow,
                Some(runtime),
                async |flow: UdpFlow, stream: Stream| {
                    let socket = compio::net::UdpSocket::bind(flow.local).await?;
                    socket.connect(flow.peer).await?;

                    let task = stream.run(async move |mut buf| {
                        let BufResult(result, buf) = if flow.is_sender {
                            socket.send(buf).await
                        } else {
                            buf.clear();
                            socket.recv(buf).await
                        };

                        Ok((result?, buf))
                    });
                    compio::runtime::spawn(task).detach();
                    Ok(())
                },
            )
            .await
        }),
        Runtime::Smol => {
            let executor = LocalExecutor::new();

            smol::block_on(executor.run(async {
                run(
                    flow,
                    Some(runtime),
                    async |flow: UdpFlow, stream: Stream| {
                        let socket = smol::net::UdpSocket::bind(flow.local).await?;
                        socket.connect(flow.peer).await?;

                        let task = stream.run(async move |mut buf| {
                            let n = if flow.is_sender {
                                socket.send(&buf).await?
                            } else {
                                socket.recv(&mut buf).await?
                            };

                            Ok((n, buf))
                        });

                        executor.spawn(task).detach();
                        Ok(())
                    },
                )
                .await
            }))
        }
    }
}
