#[path = "../../../benches/support/profile.rs"]
mod profile;

use std::io::{self, Read, Write};
use std::process;
use std::sync::atomic::{AtomicU64, Ordering};
use std::thread::Builder;

use anyhow::{Result, anyhow, ensure};
use arctic_rt::io::msg::MsgHdr;
use compio::BufResult;
use net_benches::traffic::UDP_WARMUP;
use net_benches::{Runtime, UdpServer, parameters, sockets};
use serde_json::json;
use smol::LocalExecutor;

use crate::profile::Profile;

static ECHOED: AtomicU64 = AtomicU64::new(0);

trait EchoBuffer {
    fn is_warmup(&mut self) -> Result<bool>;
}

impl EchoBuffer for Vec<u8> {
    fn is_warmup(&mut self) -> Result<bool> {
        Ok(self.first().is_some_and(|byte| byte & UDP_WARMUP != 0))
    }
}

impl EchoBuffer for MsgHdr<Vec<u8>> {
    fn is_warmup(&mut self) -> Result<bool> {
        let mut buf = self
            .pop_buffer()
            .ok_or_else(|| anyhow!("missing UDP buffer"))?;

        let result = buf.is_warmup();
        self.add_buffer(buf);
        result
    }
}

async fn serve<B: EchoBuffer>(
    mut buffer: B,
    size: usize,
    echo: impl AsyncFn(B) -> Result<(usize, B)>,
) -> Result<()> {
    let socket = sockets::bound(libc::IPPROTO_UDP);

    Builder::new().spawn(move || {
        let _ = io::stdin().read(&mut [0]);
        let report = json!({"echoed": ECHOED.load(Ordering::Relaxed), "socket": socket});
        let _ = writeln!(io::stdout(), "{report}");
        process::exit(0);
    })?;

    writeln!(io::stdout(), "READY")?;
    io::stdout().flush()?;

    loop {
        let (sent, returned) = echo(buffer).await?;
        ensure!(sent == size, "short UDP send");
        buffer = returned;

        if !buffer.is_warmup()? {
            ECHOED.fetch_add(1, Ordering::Relaxed);
        }
    }
}

fn main() -> Result<()> {
    let server: UdpServer = parameters()?;
    let address = server.address;
    let size = server.payload_bytes;
    let profile = Profile::Matched;
    let buffer = vec![0u8; size];

    match server.runtime {
        Runtime::Arctic => profile.arctic().build()?.block_on(async {
            let socket = arctic_rt::io::UdpSocket::bind(address).await?;
            let mut msg = MsgHdr::new();
            msg.add_buffer(buffer);

            serve(msg, size, async |mut msg| {
                // The received sender address becomes the destination of the same message.
                msg.prepare_recv_addr();
                let (received, msg) = socket.recvmsg(msg, libc::MSG_TRUNC as u32).await?;
                ensure!(received? == size, "unexpected UDP payload size");
                let (sent, msg) = socket.send_msg(msg, 0, 0).await?;
                Ok((sent?, msg))
            })
            .await
        })?,
        Runtime::Tokio => profile.tokio().enable_io().build()?.block_on(async {
            let socket = tokio::net::UdpSocket::bind(address).await?;

            serve(buffer, size, async |mut buf| {
                let (n, peer) = socket.recv_from(&mut buf).await?;
                ensure!(n == size, "unexpected UDP payload size");
                Ok((socket.send_to(&buf, peer).await?, buf))
            })
            .await
        }),
        Runtime::TokioUring => profile.tokio_uring().start(async {
            let socket = tokio_uring::net::UdpSocket::bind(address).await?;

            serve(buffer, size, async |buf| {
                let (result, buf) = socket.recv_from(buf).await;
                let (n, peer) = result?;
                ensure!(n == size, "unexpected UDP payload size");
                let (sent, buf) = socket.send_to(buf, peer).await;
                Ok((sent?, buf))
            })
            .await
        }),
        Runtime::Monoio => profile.monoio().build()?.block_on(async {
            let socket = monoio::net::udp::UdpSocket::bind(address)?;

            serve(buffer, size, async |buf| {
                let (result, buf) = socket.recv_from(buf).await;
                let (n, peer) = result?;
                ensure!(n == size, "unexpected UDP payload size");
                let (sent, buf) = socket.send_to(buf, peer).await;
                Ok((sent?, buf))
            })
            .await
        }),
        Runtime::Glommio => {
            let executor = profile.glommio().make().map_err(|e| anyhow!("{e}"))?;

            executor.run(async {
                let socket = glommio::net::UdpSocket::bind(address).map_err(|e| anyhow!("{e}"))?;

                serve(buffer, size, async |mut buf| {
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
        Runtime::Compio => profile.compio().block_on(async {
            let socket = compio::net::UdpSocket::bind(address).await?;

            serve(buffer, size, async |mut buf| {
                buf.clear();
                let BufResult(result, buf) = socket.recv_from(buf).await;
                let (n, peer) = result?;
                ensure!(n == size, "unexpected UDP payload size");
                let BufResult(sent, buf) = socket.send_to(buf, peer).await;
                Ok((sent?, buf))
            })
            .await
        }),
        Runtime::Smol => {
            let executor = LocalExecutor::new();

            smol::block_on(executor.run(async {
                let socket = smol::net::UdpSocket::bind(address).await?;

                serve(buffer, size, async |mut buf| {
                    let (n, peer) = socket.recv_from(&mut buf).await?;
                    ensure!(n == size, "unexpected UDP payload size");
                    Ok((socket.send_to(&buf, peer).await?, buf))
                })
                .await
            }))
        }
    }
}

////////////////////////////////////////////////////////////////////////////////

#[cfg(test)]
mod tests {
    use anyhow::Result;
    use arctic_rt::io::msg::MsgHdr;
    use test_case::test_case;

    use super::EchoBuffer;

    #[test_case(0x80, true)]
    #[test_case(0x7f, false)]
    fn arctic_preserves_echo_buffer(byte: u8, expected: bool) -> Result<()> {
        let mut msg = MsgHdr::new();
        msg.add_buffer(vec![byte, 42]);
        assert_eq!(msg.is_warmup()?, expected);
        assert_eq!(msg.pop_buffer(), Some(vec![byte, 42]));
        Ok(())
    }
}
