#[path = "../../../benches/support/profile.rs"]
mod profile;

use anyhow::{Result, anyhow};
use compio::BufResult;
use net_benches::udp_flow::run;
use net_benches::{Runtime, UdpFlowServer, parameters};
use smol::LocalExecutor;

use crate::profile::Profile;

fn main() -> Result<()> {
    let UdpFlowServer { runtime, flow } = parameters()?;
    let profile = Profile::Matched;

    match runtime {
        Runtime::Arctic => profile.arctic().build()?.block_on(async {
            let socket = arctic_rt::io::UdpSocket::bind(flow.local).await?;
            socket.connect(flow.peer).await?;

            run(flow, async |buf| {
                let (result, buf) = if flow.is_sender {
                    socket.send(buf).await?
                } else {
                    socket.recv(buf).await?
                };

                Ok((result?, buf))
            })
            .await
        })?,
        Runtime::Tokio => profile.tokio().enable_io().build()?.block_on(async {
            let socket = tokio::net::UdpSocket::bind(flow.local).await?;
            socket.connect(flow.peer).await?;

            run(flow, async |mut buf| {
                let n = if flow.is_sender {
                    socket.send(&buf).await?
                } else {
                    socket.recv(&mut buf).await?
                };

                Ok((n, buf))
            })
            .await
        }),
        Runtime::TokioUring => profile.tokio_uring().start(async {
            let socket = tokio_uring::net::UdpSocket::bind(flow.local).await?;
            socket.connect(flow.peer).await?;

            run(flow, async |buf| {
                let (result, buf) = if flow.is_sender {
                    socket.send(buf).await
                } else {
                    socket.read(buf).await
                };

                Ok((result?, buf))
            })
            .await
        }),
        Runtime::Monoio => profile.monoio().build()?.block_on(async {
            let socket = monoio::net::udp::UdpSocket::bind(flow.local)?;
            socket.connect(flow.peer).await?;

            run(flow, async |buf| {
                let (result, buf) = if flow.is_sender {
                    socket.send(buf).await
                } else {
                    socket.recv(buf).await
                };

                Ok((result?, buf))
            })
            .await
        }),
        Runtime::Glommio => {
            let executor = profile.glommio().make().map_err(|e| anyhow!("{e}"))?;

            executor.run(async {
                let socket =
                    glommio::net::UdpSocket::bind(flow.local).map_err(|e| anyhow!("{e}"))?;

                socket
                    .connect(flow.peer)
                    .await
                    .map_err(|e| anyhow!("{e}"))?;

                run(flow, async |mut buf| {
                    let result = if flow.is_sender {
                        socket.send(&buf).await
                    } else {
                        socket.recv(&mut buf).await
                    };

                    Ok((result.map_err(|e| anyhow!("{e}"))?, buf))
                })
                .await
            })
        }
        Runtime::Compio => profile.compio().block_on(async {
            let socket = compio::net::UdpSocket::bind(flow.local).await?;
            socket.connect(flow.peer).await?;

            run(flow, async |mut buf| {
                let BufResult(result, buf) = if flow.is_sender {
                    socket.send(buf).await
                } else {
                    buf.clear();
                    socket.recv(buf).await
                };

                Ok((result?, buf))
            })
            .await
        }),
        Runtime::Smol => {
            let executor = LocalExecutor::new();

            smol::block_on(executor.run(async {
                let socket = smol::net::UdpSocket::bind(flow.local).await?;
                socket.connect(flow.peer).await?;

                run(flow, async |mut buf| {
                    let n = if flow.is_sender {
                        socket.send(&buf).await?
                    } else {
                        socket.recv(&mut buf).await?
                    };

                    Ok((n, buf))
                })
                .await
            }))
        }
    }
}
