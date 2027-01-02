use std::cell::Cell;
use std::io;
use std::net::SocketAddr;
use std::rc::Rc;
use std::time::{Duration, Instant};

use anyhow::Result;
use common::proto::{HalfClose, TcpServer, WorkerReport};
use common::tcp::PendingRequest;
use futures_lite::future;
#[cfg(any(feature = "glommio", feature = "smol"))]
use futures_lite::io::{AsyncRead, AsyncReadExt, AsyncWrite, AsyncWriteExt};
use serde_json::json;

use crate::control::{bound, tcp_ready};

#[cfg(any(
    feature = "arctic-rt",
    feature = "compio",
    feature = "monoio",
    feature = "glommio",
    feature = "tokio-uring"
))]
pub use common::SQ_ENTRIES;

#[cfg(any(feature = "arctic-rt", feature = "compio", feature = "tokio"))]
pub use common::EVENT_INTERVAL;

pub async fn serve<S>(
    server: TcpServer,
    accept: impl AsyncFn() -> Result<S>,
    spawn: impl Fn(S, Rc<Cell<u64>>) -> Result<()>,
) -> Result<WorkerReport> {
    let socket = bound(libc::IPPROTO_TCP);
    let resets = Rc::new(Cell::new(0));
    let mut accepted = 0_u64;

    let listen = async {
        loop {
            spawn(accept().await?, Rc::clone(&resets))?;
            accepted += 1;
        }
    };

    let mut metrics = future::or(tcp_ready()?, listen).await?;

    if server.is_abrupt {
        // The control channel may overtake the last reset on the data network.
        let start = Instant::now();

        while resets.get() < accepted && start.elapsed() < Duration::from_secs(2) {
            future::yield_now().await;
        }

        metrics["resets"] = json!(resets.get());
    }

    metrics["accepted"] = json!(accepted);
    metrics["socket"] = socket;
    Ok(WorkerReport(metrics))
}

pub async fn connection(
    task: impl Future<Output = Result<()>>,
    resets: Rc<Cell<u64>>,
    is_abrupt: bool,
) {
    if let Err(error) = task.await {
        let is_reset = error
            .downcast_ref::<io::Error>()
            .is_some_and(|e| e.kind() == io::ErrorKind::ConnectionReset);

        if is_abrupt && is_reset {
            resets.set(resets.get() + 1);
        } else {
            eprintln!("connection failed: {error:#}");
        }
    }
}

// Each pump owns one bounded buffer. EOF closes only the destination's write half.
pub async fn route<S, R, W>(
    client: S,
    server: TcpServer,
    connect: impl AsyncFnOnce(SocketAddr) -> Result<S>,
    split: impl AsyncFn(S) -> Result<(R, W)>,
    pump: impl AsyncFn(R, W, TcpServer) -> Result<()>,
) -> Result<()> {
    let (client_rx, client_tx) = split(client).await?;

    let Some(address) = server.upstream else {
        return pump(client_rx, client_tx, server).await;
    };

    let (backend_rx, backend_tx) = split(connect(address).await?).await?;
    let upload = pump(client_rx, backend_tx, server);
    let download = pump(backend_rx, client_tx, server);
    future::try_zip(upload, download).await?;
    Ok(())
}

pub async fn transfer(
    buffer_bytes: usize,
    half_close: Option<HalfClose>,
    mut read: impl AsyncFnMut(Vec<u8>) -> Result<(usize, Vec<u8>)>,
    mut write: impl AsyncFnMut(Vec<u8>, usize) -> Result<Vec<u8>>,
) -> Result<()> {
    let mut buffer = vec![0; buffer_bytes];
    let mut pending = half_close.map(PendingRequest::new);

    loop {
        let (received, returned) = read(buffer).await?;
        buffer = returned;

        if received == 0 {
            break;
        }

        if let Some(request) = &mut pending {
            request.consume(&buffer[..received])?;
        } else {
            buffer = write(buffer, received).await?;
        }
    }

    // Receiving the expected byte count is not enough. Only EOF permits a response.
    if let (Some(spec), Some(request)) = (half_close, pending) {
        let tag = request.finish()?;
        buffer.clear();
        buffer.resize(buffer_bytes, tag);
        let mut remaining = spec.response_bytes;

        while remaining > 0 {
            let n = remaining.min(buffer_bytes);
            buffer = write(buffer, n).await?;
            remaining -= n;
        }
    }

    Ok(())
}

#[cfg(any(feature = "glommio", feature = "smol"))]
pub async fn futures_pump(
    mut stream: impl AsyncRead + Unpin,
    mut writer: impl AsyncWrite + Unpin,
    server: TcpServer,
) -> Result<()> {
    transfer(
        server.buffer_bytes,
        server.half_close,
        async |mut buffer| {
            let count = stream.read(&mut buffer).await?;
            Ok((count, buffer))
        },
        async |buffer, n| {
            writer.write_all(&buffer[..n]).await?;
            Ok(buffer)
        },
    )
    .await?;

    writer.close().await?;
    Ok(())
}
////////////////////////////////////////////////////////////////////////////////

#[cfg(test)]
mod tests {
    use std::cell::Cell;

    use anyhow::Result;
    use common::proto::HalfClose;

    const BUFFER_SIZE: usize = 16 * 1024;

    use super::transfer;

    #[test]
    fn response_waits_for_eof_after_the_entire_request() -> Result<()> {
        let spec = HalfClose {
            request_bytes: 5,
            response_bytes: BUFFER_SIZE + 1,
        };

        let mut reads = [2, 3, 0].into_iter();
        let has_eof = Cell::new(false);
        let mut writes = Vec::new();

        futures_lite::future::block_on(transfer(
            BUFFER_SIZE,
            Some(spec),
            async |mut buffer| {
                let n = reads.next().expect("no reads after EOF");
                buffer[..n].fill(0x55);
                has_eof.set(n == 0);
                Ok((n, buffer))
            },
            async |buffer, n| {
                assert!(has_eof.get(), "response started before FIN");
                assert!(buffer[..n].iter().all(|&b| b == 0xaa));
                writes.push(n);
                Ok(buffer)
            },
        ))?;

        assert_eq!(writes, [BUFFER_SIZE, 1]);
        Ok(())
    }
}
