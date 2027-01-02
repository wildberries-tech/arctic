use std::path::PathBuf;

use anyhow::{Context, Result, ensure};
use cross_sysroot::{GlibcVersion, Target, Toolchain, glibc};

pub const DEFAULT: &str = "x86_64-unknown-linux-gnu";

// Glommio needs copy_file_range and statx, both available since glibc 2.28.
const BASELINE: GlibcVersion = GlibcVersion::new(2, 28, 0);

fn target(triple: &str, version: Option<&str>) -> Result<Target> {
    ensure!(
        triple.ends_with("-linux-gnu"),
        "expected a Linux glibc target"
    );

    let minimum = Target::parse(triple)?
        .glibc()
        .context("missing glibc ABI")?;

    let baseline = minimum.max(BASELINE);

    let version = match version {
        Some(value) => value.parse::<GlibcVersion>()?,
        None => baseline,
    };

    let target = Target::parse(&format!("{triple}.{version}"))?;
    glibc::check_version(&target)?;
    Ok(target)
}

pub fn prepare(triple: &str, version: Option<&str>) -> Result<PathBuf> {
    let target = target(triple, version)?;
    let toolchain = Toolchain::detect()?;

    let sysroot = cross_sysroot::prepare(&toolchain, &target)
        .with_context(|| format!("generating sysroot for {target}"))?;

    Ok(sysroot.effective_dir())
}

////////////////////////////////////////////////////////////////////////////////

#[cfg(test)]
mod tests {
    use anyhow::Result;
    use cross_sysroot::GlibcVersion;
    use test_case::test_case;

    use super::{DEFAULT, target};

    #[test_case(None, 28)]
    #[test_case(Some("2.17"), 17)]
    #[test_case(Some("2.36"), 36)]
    fn selects_link_abi(version: Option<&str>, minor: u8) -> Result<()> {
        let abi = target(DEFAULT, version)?.glibc();
        assert_eq!(abi, Some(GlibcVersion::new(2, minor, 0)));
        Ok(())
    }

    #[test]
    fn rejects_unsupported_abi_before_preparing_toolchain() {
        assert!(target(DEFAULT, Some("2.12")).is_err());
        assert!(target("x86_64-unknown-linux-musl", None).is_err());
    }
}
