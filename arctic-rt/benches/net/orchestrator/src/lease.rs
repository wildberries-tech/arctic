use std::collections::BTreeSet;
use std::hash::{BuildHasher, RandomState};
use std::sync::Arc;
use std::time::Duration;

use anyhow::{Context, Result, ensure};
use arctic_rt_bench_support::runtimes::tokio;
use arctic_rt_bench_support::runtimes::tokio::time::timeout;
use openssh::{ChildStdin, Session};
use tokio::sync::watch;
use tokio::task::JoinHandle;

use crate::process::Process;

#[derive(Debug)]
pub(crate) struct Lease {
    pub directory: String,
    input: ChildStdin,
    guard: JoinHandle<Result<()>>,
}

impl Lease {
    pub async fn open(
        session: &Arc<Session>,
        names: &BTreeSet<&str>,
        lifetime: watch::Receiver<()>,
    ) -> Result<Self> {
        // A delayed EOF from an old connection must never remove a replacement deployment.
        let directory = directory_name();
        let request = command(&directory, names)?;
        let mut process = Process::spawn(session, request, "deployment guard").await?;
        process.ready().await?;
        let input = process.input()?.take().context("missing guard stdin")?;

        // Guard exit invalidates the deployment even when another role is busy.
        let guard = tokio::spawn(async move {
            let _lifetime = lifetime;
            let event = process.next_event().await?;
            ensure!(event.is_none(), "unexpected deployment guard event");
            Ok(())
        });

        Ok(Self {
            directory,
            input,
            guard,
        })
    }

    pub async fn release(self) -> Result<()> {
        drop(self.input);

        timeout(Duration::from_secs(5), self.guard)
            .await
            .context("remote cleanup timed out")??
    }
}

fn directory_name() -> String {
    let id = RandomState::new().hash_one("deployment");
    format!(".net-bench-{id:016x}")
}

fn command(directory: &str, names: &BTreeSet<&str>) -> Result<String> {
    let mut files = String::new();

    for name in names {
        let is_valid =
            !name.is_empty() && name.bytes().all(|b| b.is_ascii_alphanumeric() || b == b'_');

        ensure!(is_valid, "invalid worker name {name:?}");
        files.push_str(&format!(" {directory}/{name}"));
    }

    ensure!(!files.is_empty(), "empty deployment");

    // The remote shell owns the directory before the first SFTP write. EOF also arrives
    // when the controller is killed. Never glob or recursively delete unknown entries.
    Ok(format!(
        r#"umask 077
mkdir {directory} || exit 1
trap 'rm -f{files} && rmdir {directory} || exit 1' EXIT
trap 'exit 1' HUP INT TERM
printf '%s\n' '"ready"'
read -r end || :"#
    ))
}

////////////////////////////////////////////////////////////////////////////////

#[cfg(test)]
mod tests {
    use std::collections::BTreeSet;
    use std::env;
    use std::fs;
    use std::io::{BufRead, BufReader};
    use std::process::{Command, Stdio};

    use anyhow::{Context, Result};
    use test_case::test_case;

    use super::{command, directory_name};

    #[test_case("../other")]
    #[test_case("*")]
    #[test_case("tcp;exit")]
    #[test_case("")]
    fn rejects_invalid_names(name: &str) {
        assert!(command(&directory_name(), &BTreeSet::from([name])).is_err());
    }

    #[test]
    fn eof_removes_partial_upload_but_colliding_guard_cannot_claim_it() -> Result<()> {
        let directory = directory_name();
        let root = env::temp_dir();
        let path = root.join(&directory);
        let script = command(&directory, &BTreeSet::from(["tcp_echo", "udp_flow"]))?;
        let mut shell = Command::new("sh");
        shell.current_dir(root).arg("-c").arg(script);

        let mut guard = shell.stdin(Stdio::piped()).stdout(Stdio::piped()).spawn()?;
        let output = guard.stdout.take().context("missing guard output")?;
        let mut ready = String::new();
        BufReader::new(output).read_line(&mut ready)?;
        assert_eq!(ready, "\"ready\"\n");
        let binary = path.join("tcp_echo");
        fs::write(&binary, b"partial")?;

        let collision = shell.stdin(Stdio::null()).output()?;
        assert!(!collision.status.success());
        assert_eq!(fs::read(&binary)?, b"partial");

        drop(guard.stdin.take());
        assert!(guard.wait()?.success());
        assert!(!path.try_exists()?);
        Ok(())
    }
}
