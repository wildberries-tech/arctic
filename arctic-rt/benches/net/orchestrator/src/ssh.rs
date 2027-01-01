use std::env;
use std::num::NonZeroUsize;
use std::path::{Path, PathBuf};
use std::time::Duration;

use anyhow::{Context, Result, ensure};
use openssh::{ControlPersist, KnownHosts, Session, SessionBuilder};

use crate::Machine;

#[derive(Debug, Default, Clone)]
pub enum SshConfig {
    #[default]
    /// Use machine settings and SSH defaults without reading a config file.
    Disabled,
    /// Read ~/.ssh/config if present.
    Default,
    /// Require a specific SSH config file.
    File(PathBuf),
}

fn expand_home(path: &Path) -> Result<PathBuf> {
    let Ok(relative) = path.strip_prefix("~") else {
        return Ok(path.to_owned());
    };

    Ok(env::home_dir().context("No home directory")?.join(relative))
}

pub(crate) async fn connect(machine: &Machine, config: &SshConfig) -> Result<Session> {
    let destination = &machine.ssh;

    ensure!(
        !destination.is_empty() && !destination.starts_with('-'),
        "invalid SSH destination"
    );

    let mut builder = SessionBuilder::default();

    builder
        .known_hosts_check(KnownHosts::Strict)
        .connect_timeout(Duration::from_secs(10))
        .server_alive_interval(Duration::from_secs(5))
        .control_persist(ControlPersist::IdleFor(
            NonZeroUsize::new(30).context("invalid idle timeout")?,
        ));

    match config {
        SshConfig::Default => (),
        SshConfig::Disabled => {
            builder.config_file("/dev/null");
        }
        SshConfig::File(path) => {
            builder.config_file(expand_home(path)?);
        }
    }

    if let Some(port) = machine.ssh_port {
        builder.port(port);
    }

    if let Some(path) = &machine.identity_file {
        builder.keyfile(expand_home(path)?);
    }

    Ok(builder.connect_mux(destination).await?)
}
