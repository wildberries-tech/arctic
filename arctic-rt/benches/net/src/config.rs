use std::collections::BTreeMap;
use std::fs;
use std::path::{Path, PathBuf};
use std::time::Duration;

use anyhow::{Context, Result, ensure};
use orchestrator::{Build, Libc, Machines, Options, SshConfig};
use serde::Deserialize;

use crate::scenario::{Addresses, Measurement, Scenarios, Schedule};

#[derive(Debug, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct Config {
    pub machines: Machines,
    #[serde(default)]
    measurement: Measurement,
    scenarios: Scenarios,
    ssh_config: Option<SshSettings>,
    attempt_timeout_ms: Option<u64>,
    #[serde(default)]
    sysroots: BTreeMap<String, PathBuf>,
}

#[derive(Debug, Deserialize)]
#[serde(untagged)]
enum SshSettings {
    Enabled(bool),
    File(PathBuf),
}

impl Config {
    pub fn read(path: &Path) -> Result<Self> {
        let text =
            fs::read_to_string(path).with_context(|| format!("reading {}", path.display()))?;

        let mut config: Self =
            toml::from_str(&text).with_context(|| format!("parsing {}", path.display()))?;

        let base = path.parent().context("missing configuration directory")?;

        for root in config.sysroots.values_mut() {
            *root = base.join(&*root);
        }

        if let Some(SshSettings::File(file)) = &mut config.ssh_config
            && !file.starts_with("~")
        {
            *file = base.join(&*file);
        }

        let machines = [&mut config.machines.server, &mut config.machines.loadgen]
            .into_iter()
            .chain(&mut config.machines.upstream);

        for machine in machines {
            if let Some(file) = &mut machine.identity_file
                && !file.starts_with("~")
            {
                *file = base.join(&*file);
            }
        }

        Ok(config)
    }

    pub fn schedule(&self) -> Result<Schedule> {
        let server = self
            .machines
            .server
            .ip
            .context("missing machines.server.ip")?;

        let addresses = Addresses {
            server,
            loadgen: self.machines.loadgen.ip,
            upstream: self.machines.upstream.as_ref().and_then(|m| m.ip),
        };

        self.scenarios.plan(addresses, self.measurement)
    }

    pub fn options(&self, target_dir: &Path) -> Result<Options> {
        let ssh_config = match &self.ssh_config {
            None | Some(SshSettings::Enabled(false)) => SshConfig::Disabled,
            Some(SshSettings::Enabled(true)) => SshConfig::Default,
            Some(SshSettings::File(path)) => SshConfig::File(path.clone()),
        };

        let mut options = Options {
            binaries: target_dir.join("net"),
            ssh_config,
            ..Options::default()
        };

        if let Some(ms) = self.attempt_timeout_ms {
            ensure!(ms > 0, "attempt_timeout_ms must be positive");
            options.attempt_timeout = Duration::from_millis(ms);
        }

        Ok(options)
    }

    pub fn sysroot(&self, build: &Build<'_>, target_dir: &Path) -> Result<Option<PathBuf>> {
        let triple = &build.target.triple;

        let configured = self
            .sysroots
            .get(build.package)
            .or_else(|| self.sysroots.get(triple));

        let path = match configured {
            Some(path) => path.clone(),
            // Rust ships the musl startup objects and libc with the target.
            None if build.target.libc == Libc::Musl => PathBuf::from("/"),
            None => target_dir.join("sysroot").join(triple),
        };

        if configured.is_none() && build.target.libc == Libc::Glibc && !path.try_exists()? {
            return Ok(None);
        }

        ensure!(
            path.is_dir(),
            "missing sysroot {} for {} ({triple}), configure [sysroots]",
            path.display(),
            build.package
        );

        Ok(Some(path))
    }
}

////////////////////////////////////////////////////////////////////////////////

#[cfg(test)]
mod tests {
    use std::collections::BTreeSet;
    use std::fs;
    use std::path::Path;

    use anyhow::Result;
    use orchestrator::{Build, BuildTarget, Libc, SshConfig};

    use super::Config;

    const TARGET: &str = "x86_64-unknown-linux-gnu";

    #[test]
    fn automatic_sysroot_respects_local_overrides() -> Result<()> {
        let mut config: Config = toml::from_str(include_str!("../example.toml"))?;
        let dir = tempfile::tempdir()?;
        let root = dir.path();

        let target = BuildTarget {
            triple: TARGET.into(),
            arch: "x86_64",
            libc: Libc::Glibc,
            libc_version: None,
            kernel_release: String::new(),
            distro: None,
            version_id: None,
            codename: None,
        };

        let build = Build {
            package: "server",
            binary: "tcp_echo",
            target: &target,
        };

        assert_eq!(config.sysroot(&build, root)?, None);
        let local = root.join("sysroot").join(TARGET);
        fs::create_dir_all(&local)?;
        assert_eq!(config.sysroot(&build, root)?, Some(local));

        config.sysroots.insert(TARGET.into(), root.to_owned());
        assert_eq!(config.sysroot(&build, root)?.as_deref(), Some(root));
        config
            .sysroots
            .insert("server".into(), root.join("missing"));
        assert!(config.sysroot(&build, root).is_err());
        Ok(())
    }

    #[test]
    fn all_example_sections_can_run_together() -> Result<()> {
        let example = include_str!("../example.toml").replace("enabled = false", "enabled = true");
        let config: Config = toml::from_str(&example)?;
        let schedule = config.schedule()?;
        let scenarios: BTreeSet<_> = schedule.plans().iter().map(|plan| &plan.scenario).collect();
        assert_eq!(scenarios.len(), 16);
        Ok(())
    }

    #[test]
    fn example_configuration() -> Result<()> {
        let root = Path::new(env!("CARGO_MANIFEST_DIR"));
        let config = Config::read(&root.join("example.toml"))?;
        let options = config.options(root)?;
        let schedule = config.schedule()?;

        std::assert_matches!(options.ssh_config, SshConfig::Default);
        assert_eq!(schedule.plans().len(), 12);
        assert_eq!(schedule.attempts().count(), 36);
        Ok(())
    }
}
