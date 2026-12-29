//! Prepare a local, link-only Debian Bookworm sysroot for the x86-64 workers.

use std::fs;
use std::path::Path;
use std::process::{self, Command};

use anyhow::{Context, Result, ensure};

// SHA-256 values from Debian Bookworm main/binary-amd64/Packages, 2026-07-11.
const PACKAGES: [(&str, &str); 4] = [
    (
        "glibc/libc6_2.36-9+deb12u14_amd64.deb",
        "ba4f88f73dbc3ae9055f3c20f4523bfdbaf1ad13ff95e258924f77d20b4fbedf",
    ),
    (
        "glibc/libc6-dev_2.36-9+deb12u14_amd64.deb",
        "0218fc2befcd784c1b0c6292c0a137ce89fad054efaa579ad083bee0f2c01aae",
    ),
    (
        "gcc-12/libgcc-s1_12.2.0-14+deb12u1_amd64.deb",
        "3016e62cb4b7cd8038822870601f5ed131befe942774d0f745622cc77d8a88f7",
    ),
    (
        "gcc-12/libgcc-12-dev_12.2.0-14+deb12u1_amd64.deb",
        "d720259380a84f2ffc6fe516eff5cbe9c8a005138e8d6a5748747ba4b3404a82",
    ),
];

fn run(dir: &Path, tool: &str, args: &[&str]) -> Result<()> {
    let status = Command::new(tool)
        .current_dir(dir)
        .args(args)
        .status()
        .with_context(|| format!("starting {tool}"))?;

    ensure!(status.success(), "{tool} exited with {status}");
    Ok(())
}

fn extract(dir: &Path, package: &str, digest: &str) -> Result<()> {
    let url = format!("https://deb.debian.org/debian/pool/main/g/{package}");
    eprintln!("Fetching {url}");

    run(
        dir,
        "curl",
        &["-fsSL", "--retry", "2", "-o", "package.deb", &url],
    )?;

    fs::write(dir.join("checksum"), format!("{digest}  package.deb\n"))?;
    run(dir, "sha256sum", &["--check", "checksum"])?;

    // Extract only the data archive. Never run Debian package installation scripts.
    run(dir, "ar", &["x", "package.deb", "data.tar.xz"])?;
    run(dir, "tar", &["-xJf", "data.tar.xz", "-C", "root"])?;
    fs::remove_file(dir.join("data.tar.xz"))?;
    Ok(())
}

// Absolute links in Debian packages would resolve against the controller's filesystem.
fn localize_links(root: &Path) -> Result<()> {
    for dir in ["lib64", "usr/lib/x86_64-linux-gnu"] {
        for entry in fs::read_dir(root.join(dir))? {
            let entry = entry?;

            if !entry.file_type()?.is_symlink() {
                continue;
            }

            let path = entry.path();
            let target = fs::read_link(&path)?;

            if let Ok(relative) = target.strip_prefix("/") {
                fs::remove_file(&path)?;
                fs::hard_link(root.join(relative), path)?;
            }
        }
    }

    Ok(())
}

fn main() -> Result<()> {
    let parent = Path::new(env!("CARGO_MANIFEST_DIR")).join("target/sysroot");
    let destination = parent.join("bookworm-amd64");

    if destination.is_dir() {
        eprintln!("Already prepared {}", destination.display());
        return Ok(());
    }

    fs::create_dir_all(&parent)?;
    let staging = parent.join(format!(".prepare-{}", process::id()));
    fs::create_dir(&staging)?;

    let result = (|| -> Result<()> {
        let root = staging.join("root");
        fs::create_dir(&root)?;

        for (package, digest) in PACKAGES {
            extract(&staging, package, digest).with_context(|| format!("preparing {package}"))?;
        }

        localize_links(&root)?;
        fs::rename(root, &destination)?;
        Ok(())
    })();

    let cleanup = fs::remove_dir_all(staging);
    result?;
    cleanup?;
    eprintln!("Prepared {}", destination.display());
    Ok(())
}
