pub mod probe;
pub mod proto;
#[cfg(feature = "tokio")]
pub mod proxy;
pub mod sockets;
pub mod tcp;
pub mod udp;

// The worker builders and the controller's reports share the matched server profile.
pub const SQ_ENTRIES: u32 = 1024;
pub const EVENT_INTERVAL: usize = 61;

pub const TIMEOUT: std::time::Duration = std::time::Duration::from_secs(10);

#[cfg(feature = "tokio")]
pub async fn timed<T>(operation: impl Future<Output = std::io::Result<T>>) -> anyhow::Result<T> {
    use anyhow::Context;
    use tokio::time::timeout;

    Ok(timeout(TIMEOUT, operation)
        .await
        .context("Tokio I/O timed out")??)
}

#[cfg(feature = "tokio")]
pub async fn wait_for(expected: proto::Command) -> anyhow::Result<()> {
    use anyhow::ensure;
    use tokio::io::{AsyncBufReadExt, BufReader, stdin};

    let mut line = String::new();
    BufReader::new(stdin()).read_line(&mut line).await?;
    let command: proto::Command = serde_json::from_str(&line)?;

    ensure!(
        command == expected,
        "expected {expected:?}, received {command:?}"
    );

    Ok(())
}
