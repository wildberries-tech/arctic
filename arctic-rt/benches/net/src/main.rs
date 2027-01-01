pub mod builder;
mod config;
mod controller;
#[cfg(test)]
mod fixtures;
mod report;
pub mod scenario;
mod sysroot;

use std::path::PathBuf;

use anyhow::{Context, Result};
use arctic_rt_bench_support::runtimes::tokio;
use clap::Parser;

use self::config::Config;

/// Run distributed network benchmarks and generate HTML and JSON reports.
#[derive(Debug, Parser)]
#[command(
    version,
    after_help = "Measurements are written to stdout as JSON Lines. Progress and diagnostics go to stderr."
)]
struct Cli {
    /// TOML file describing hosts and scenarios.
    #[arg(
        value_name = "CONFIG.toml",
        required_unless_present = "prepare_sysroot"
    )]
    config: Option<PathBuf>,

    /// Report parent directory (default: Cargo's target/reports).
    #[arg(value_name = "OUTPUT_DIR", requires = "config")]
    output: Option<PathBuf>,

    /// Alternative to the positional output directory.
    #[arg(short = 'o', long, value_name = "DIR", conflicts_with = "output")]
    output_dir: Option<PathBuf>,

    /// Prepare a cached Linux sysroot without SSH (default: x86_64-unknown-linux-gnu).
    #[arg(long, num_args = 0..=1, value_name = "TARGET[.GLIBC_VERSION]", default_missing_value = sysroot::DEFAULT, conflicts_with_all = ["config", "output", "output_dir"])]
    prepare_sysroot: Option<String>,

    /// Disable the terminal progress bar.
    #[arg(long)]
    no_progress: bool,
}

#[tokio::main]
async fn main() -> Result<()> {
    let args = Cli::parse();

    if let Some(spec) = args.prepare_sysroot {
        let (triple, version) = match spec.split_once('.') {
            Some((triple, version)) => (triple, Some(version)),
            None => (spec.as_str(), None),
        };

        let root = sysroot::prepare(triple, version)?;
        println!("{}", root.display());
        return Ok(());
    }

    let path = args.config.context("missing benchmark configuration")?;
    let config = Config::read(&path)?;
    let target_dir = builder::target_dir()?;

    let output = args
        .output_dir
        .or(args.output)
        .unwrap_or_else(|| target_dir.join("reports"));

    controller::run(config, &target_dir, &output, !args.no_progress).await
}

////////////////////////////////////////////////////////////////////////////////

#[cfg(test)]
mod tests {
    use std::path::Path;

    use anyhow::Result;
    use clap::{CommandFactory, Parser};
    use test_case::test_case;

    use super::{Cli, sysroot};

    #[test]
    fn valid_cli() {
        Cli::command().debug_assert();
    }

    #[test_case(&["bench.toml", "out"])]
    #[test_case(&["bench.toml", "-o", "out"])]
    #[test_case(&["--output-dir", "out", "bench.toml"])]
    fn output_directory(args: &[&str]) -> Result<()> {
        let args = Cli::try_parse_from(["net-benches", "--no-progress"].iter().chain(args))?;
        let output = args.output_dir.or(args.output);
        assert_eq!(args.config.as_deref(), Some(Path::new("bench.toml")));
        assert_eq!(output.as_deref(), Some(Path::new("out")));
        assert!(args.no_progress);
        Ok(())
    }

    #[test_case(&["--prepare-sysroot"], sysroot::DEFAULT)]
    #[test_case(&["--prepare-sysroot", "aarch64-unknown-linux-gnu.2.36"], "aarch64-unknown-linux-gnu.2.36")]
    fn prepare_without_config(args: &[&str], expected: &str) -> Result<()> {
        let args = Cli::try_parse_from(["net-benches"].iter().chain(args))?;
        assert_eq!(args.prepare_sysroot.as_deref(), Some(expected));
        Ok(())
    }

    #[test_case(&[])]
    #[test_case(&["--prepare-sysroot", "-o", "out"])]
    #[test_case(&["bench.toml", "--prepare-sysroot"])]
    #[test_case(&["bench.toml", "out", "-o", "other"])]
    fn rejects_invalid_arguments(args: &[&str]) {
        let result = Cli::try_parse_from(["net-benches"].iter().chain(args));
        assert!(result.is_err());
    }
}
