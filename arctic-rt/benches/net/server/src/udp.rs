#[cfg(feature = "arctic-rt")]
use anyhow::anyhow;
use anyhow::{Result, ensure};
#[cfg(feature = "arctic-rt")]
use arctic_rt::io::msg::MsgHdr;
use common::proto::WorkerReport;
use futures_lite::future;
use serde_json::json;

use crate::control::{bound, ready};

const UDP_WARMUP: u8 = 0x80;

pub trait EchoBuffer {
    fn is_warmup(&mut self) -> Result<bool>;
}

impl EchoBuffer for Vec<u8> {
    fn is_warmup(&mut self) -> Result<bool> {
        Ok(self.first().is_some_and(|byte| byte & UDP_WARMUP != 0))
    }
}

#[cfg(feature = "arctic-rt")]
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

pub async fn serve<B: EchoBuffer>(
    mut buffer: B,
    size: usize,
    echo: impl AsyncFn(B) -> Result<(usize, B)>,
) -> Result<WorkerReport> {
    let socket = bound(libc::IPPROTO_UDP);
    let mut echoed = 0_u64;

    let receive = async {
        loop {
            let (sent, returned) = echo(buffer).await?;
            ensure!(sent == size, "short UDP send");
            buffer = returned;
            if !buffer.is_warmup()? {
                echoed += 1;
            }
        }
    };

    future::or(ready()?, receive).await?;
    Ok(WorkerReport(json!({"echoed": echoed, "socket": socket})))
}

////////////////////////////////////////////////////////////////////////////////

#[cfg(all(test, feature = "arctic-rt"))]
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
