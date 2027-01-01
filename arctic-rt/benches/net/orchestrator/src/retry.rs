use std::time::Duration;

use anyhow::{Error, Result};
use arctic_rt_bench_support::runtimes::tokio::time::sleep;
use openssh::Error as SshError;
use openssh_sftp_client::Error as SftpError;

const DELAYS: [u64; 3] = [1, 2, 4];

// Reserve a separate UDP tag for every possible execution, including retries.
pub const TAG_STRIDE: u32 = DELAYS.len() as u32 + 1;

pub(crate) fn is_transport(error: &Error) -> bool {
    use std::io::ErrorKind;

    match error.downcast_ref::<SshError>() {
        Some(SshError::Disconnected | SshError::SshMux(_)) => true,
        Some(SshError::Connect(err)) => {
            let message = err.to_string().to_ascii_lowercase();

            matches!(
                err.kind(),
                ErrorKind::ConnectionRefused | ErrorKind::TimedOut | ErrorKind::ConnectionReset
            ) || [
                "connection closed",
                "connection reset",
                "network is unreachable",
                "no route to host",
                "connection timed out",
            ]
            .iter()
            .any(|reason| message.contains(reason))
        }
        _ => matches!(
            error.downcast_ref::<SftpError>(),
            Some(SftpError::IOError(_) | SftpError::BackgroundTaskFailure(_))
        ),
    }
}

pub(crate) async fn retry<T>(
    label: &str,
    mut operation: impl AsyncFnMut(usize) -> Result<T>,
) -> (usize, Result<T>) {
    let mut retries = 0;

    loop {
        let result = operation(retries).await;

        let Err(error) = &result else {
            return (retries, result);
        };

        let Some(&delay) = DELAYS.get(retries).filter(|_| is_transport(error)) else {
            return (retries, result);
        };

        retries += 1;
        eprintln!("{label}: SSH retry {retries} in {delay}s: {error:#}");
        sleep(Duration::from_secs(delay)).await;
    }
}

////////////////////////////////////////////////////////////////////////////////

#[cfg(test)]
mod tests {
    use anyhow::{Result, anyhow};
    use arctic_rt_bench_support::runtimes::tokio;
    use openssh::Error as SshError;

    use super::{is_transport, retry};

    #[tokio::test]
    async fn recovers_without_repeating_worker_failures() -> Result<()> {
        let mut calls = Vec::new();

        let (retries, result) = retry("test", async |index| {
            calls.push(index);

            if index == 0 {
                return Err(anyhow!(SshError::Disconnected).context("server"));
            }

            Ok(42)
        })
        .await;

        assert_eq!(result?, 42);
        assert_eq!(retries, 1);
        assert_eq!(calls, [0, 1]);

        let (retries, result) = retry::<()>("test", async |_| Err(anyhow!("broken pipe"))).await;
        assert!(result.is_err());
        assert_eq!(retries, 0);

        assert!(!is_transport(&anyhow!(SshError::Connect(
            std::io::Error::other("Host key verification failed.")
        ))));

        Ok(())
    }

    #[tokio::test]
    async fn stops_after_three_retries() {
        let (retries, result) =
            retry::<()>("test", async |_| Err(SshError::Disconnected.into())).await;

        assert!(result.is_err());
        assert_eq!(retries, 3);
    }
}
