//! Build a single Linux benchmark executable without a target C linker driver.

use std::fs;
use std::path::{Path, PathBuf};

use anyhow::{Context, Result, ensure};
use cargo::GlobalContext;
use cargo::compiler::{CompileKind, CompileTarget, UserIntent};
use cargo::ops::{self, CompileFilter, CompileOptions, Packages};
use cargo::resolver::features::CliFeatures;
use cargo::workspace::Workspace;
use cross_sysroot::{Target, glibc};

const MANIFEST: &str = concat!(env!("CARGO_MANIFEST_DIR"), "/Cargo.toml");

/// Resolve the same target directory as Cargo, including CARGO_TARGET_DIR overrides.
pub fn target_dir() -> Result<PathBuf> {
    let context = GlobalContext::default()?;
    let workspace = Workspace::new(Path::new(MANIFEST), &context)?;
    Ok(workspace.target_dir().as_path_unlocked().to_owned())
}

/// `sysroot` is the target filesystem containing libc, not the host Rust toolchain.
/// The returned path is under `target/net/<target>/<package>/bin`.
pub fn build(package: &str, binary: &str, target: &str, sysroot: &Path) -> Result<PathBuf> {
    build_with_features(package, binary, target, sysroot, &[])
}

/// Select a subset of server runtimes. An empty list enables all server features.
pub fn build_with_features(
    package: &str,
    binary: &str,
    target: &str,
    sysroot: &Path,
    features: &[&str],
) -> Result<PathBuf> {
    let root = sysroot
        .canonicalize()
        .with_context(|| format!("opening sysroot {}", sysroot.display()))?;

    ensure!(root.is_dir(), "not a sysroot directory: {}", root.display());
    let args = linker_args(target, &root)?;
    let kind = CompileKind::Target(CompileTarget::new(target, false)?);
    let mut context = GlobalContext::default()?;
    configure_std(&mut context, target)?;

    let workspace = Workspace::new(Path::new(MANIFEST), &context)?;

    let member = workspace
        .members()
        .find(|p| p.name().as_str() == package)
        .with_context(|| format!("unknown workspace package {package}"))?;

    let has_binary = member
        .targets()
        .iter()
        .any(|t| t.is_bin() && t.name() == binary);

    ensure!(has_binary, "package {package} has no binary {binary}");

    // Cargo normally uplifts identically named server and loadgen binaries to the same path.
    let output = workspace
        .target_dir()
        .as_path_unlocked()
        .join("net")
        .join(target)
        .join(package)
        .join("bin");

    let all_features = package == "server" && features.is_empty();
    let features: Vec<_> = features.iter().map(|name| name.to_string()).collect();
    let mut options = CompileOptions::new(&context, UserIntent::Build)?;
    options.spec = Packages::Packages(vec![package.to_owned()]);
    options.filter = CompileFilter::single_bin(binary.to_owned());
    options.cli_features = CliFeatures::from_command_line(&features, all_features, true)?;
    options.build_config.requested_kinds = vec![kind];
    options.build_config.requested_profile = "release".into();
    options.build_config.export_dir = Some(output.clone());
    options.target_rustc_args = Some(args);

    ops::compile(&workspace, &options)
        .with_context(|| format!("building {package}/{binary} for {target}"))?;

    let path = output.join(binary);
    ensure!(path.is_file(), "missing Cargo artifact {}", path.display());
    Ok(path)
}

fn configure_std(context: &mut GlobalContext, target: &str) -> Result<()> {
    let rustc = context.load_global_rustc(None)?;
    let (sysroot, _) = rustc.cached_output(rustc.process().arg("--print=sysroot"), 0)?;
    let rustlib = Path::new(sysroot.trim()).join("lib/rustlib");
    let libs = rustlib.join(target).join("lib");

    if libs.is_dir() && has_std(&libs)? {
        return context.configure(0, false, None, false, false, false, &None, &[], &[]);
    }

    let sources = rustlib.join("src/rust/library");

    let is_nightly = rustc.version.pre.as_str().starts_with("nightly");

    ensure!(
        is_nightly && sources.join("Cargo.lock").is_file(),
        "install rustup target {target} or use nightly with rust-src"
    );

    context.nightly_features_allowed = true;
    let flags = ["build-std=std".to_owned()];
    context.configure(0, false, None, false, false, false, &None, &flags, &[])?;
    Ok(())
}

fn has_std(libs: &Path) -> Result<bool> {
    for entry in fs::read_dir(libs)? {
        let name = entry?.file_name();
        let name = name.to_string_lossy();

        if name.starts_with("libstd-") && name.ends_with(".rlib") {
            return Ok(true);
        }
    }

    Ok(false)
}

fn linker_args(target: &str, root: &Path) -> Result<Vec<String>> {
    let (arch, abi) = target
        .split_once("-unknown-linux-")
        .context("expected a Linux target triple")?;

    ensure!(
        !arch.is_empty() && arch.bytes().all(|b| b.is_ascii_alphanumeric() || b == b'_'),
        "invalid target architecture"
    );

    let sysroot = root.to_str().context("non-UTF-8 sysroot path")?;

    let mut args = vec![
        "-Clinker=rust-lld".to_owned(),
        "-Clinker-flavor=ld.lld".to_owned(),
        format!("-Clink-arg=--sysroot={sysroot}"),
    ];

    if abi == "musl" {
        args.push("-Clink-self-contained=yes".to_owned());
        return Ok(args);
    }

    ensure!(abi == "gnu", "unsupported Linux ABI {abi}");

    if root.join("lld/crtbeginS.o").is_file() {
        let loader = glibc::ldso(&Target::parse(target)?)?;
        args.push(format!("-Clink-arg=--dynamic-linker={loader}"));
        args.push(format!("-Clink-arg=-L{sysroot}"));

        // LLD needs the special CRT pair to run legacy constructors and destructors.
        for object in ["Scrt1.o", "lld/crtbeginS.o", "lld/crtendS.o"] {
            args.push(format!("-Clink-arg={sysroot}/{object}"));
        }

        return Ok(args);
    }

    let (multiarch, loader) = glibc_paths(root, arch)?;

    let dirs = [
        root.join("usr/lib").join(multiarch),
        root.join("lib").join(multiarch),
        root.join("usr/lib64"),
        root.join("lib64"),
        root.join("usr/lib"),
        root.join("lib"),
    ];

    let crt = dirs
        .iter()
        .find(|dir| dir.join("Scrt1.o").is_file())
        .with_context(|| format!("missing {target} glibc startup files in {sysroot}"))?;

    let gcc = gcc_dir(root, multiarch, target)?;
    args.push(format!("-Clink-arg=--dynamic-linker={loader}"));

    // Unlike a compiler driver, LLD does not discover the GCC and libc directories or CRT objects.
    let search = std::iter::once(&gcc).chain(dirs.iter().filter(|dir| dir.is_dir()));

    for dir in search {
        args.push(format!("-Clink-arg=-L{}", dir.display()));
    }

    let objects = [
        crt.join("Scrt1.o"),
        crt.join("crti.o"),
        gcc.join("crtbeginS.o"),
        gcc.join("crtendS.o"),
        crt.join("crtn.o"),
    ];

    for object in objects {
        ensure!(
            object.is_file(),
            "missing startup file {}",
            object.display()
        );

        args.push(format!("-Clink-arg={}", object.display()));
    }

    Ok(args)
}

fn gcc_dir(root: &Path, multiarch: &str, target: &str) -> Result<PathBuf> {
    for triple in [multiarch, target] {
        let base = root.join("usr/lib/gcc").join(triple);

        if !base.is_dir() {
            continue;
        }

        let mut versions = Vec::new();

        for entry in fs::read_dir(base)? {
            let dir = entry?.path();

            if dir.join("crtbeginS.o").is_file() {
                versions.push(dir);
            }
        }

        let latest = versions.into_iter().max_by_key(|dir| {
            dir.file_name()
                .and_then(|s| s.to_str())
                .unwrap_or_default()
                .split('.')
                .filter_map(|n| n.parse::<u32>().ok())
                .collect::<Vec<_>>()
        });

        if let Some(dir) = latest {
            return Ok(dir);
        }
    }

    anyhow::bail!("missing GCC runtime for {target} under {}", root.display())
}

fn glibc_paths(root: &Path, arch: &str) -> Result<(&'static str, &'static str)> {
    let (multiarch, path) = match arch {
        "x86_64" => ("x86_64-linux-gnu", "/lib64/ld-linux-x86-64.so.2"),
        "aarch64" => ("aarch64-linux-gnu", "/lib/ld-linux-aarch64.so.1"),
        "riscv64gc" => ("riscv64-linux-gnu", "/lib/ld-linux-riscv64-lp64d.so.1"),
        "s390x" => ("s390x-linux-gnu", "/lib/ld64.so.1"),
        "powerpc64le" => ("powerpc64le-linux-gnu", "/lib64/ld64.so.2"),
        "i686" => ("i386-linux-gnu", "/lib/ld-linux.so.2"),
        _ => anyhow::bail!("unknown glibc interpreter for {arch}"),
    };

    ensure!(
        root.join(path.trim_start_matches('/'))
            .symlink_metadata()
            .is_ok(),
        "missing {path} in {}",
        root.display()
    );
    Ok((multiarch, path))
}

////////////////////////////////////////////////////////////////////////////////

#[cfg(test)]
mod tests {
    use std::env;
    use std::fs;
    use std::path::Path;

    use anyhow::Result;
    use test_case::test_case;

    use crate::sysroot;

    use super::{build, build_with_features, linker_args};

    #[test_case("x86_64-pc-windows-msvc")]
    #[test_case("../x86_64-unknown-linux-gnu")]
    #[test_case("x86_64-unknown-linux-gnu/other")]
    fn rejects_invalid_target(target: &str) {
        assert!(linker_args(target, Path::new("/")).is_err());
    }

    #[test]
    fn musl_uses_bundled_crt() -> Result<()> {
        let args = linker_args("x86_64-unknown-linux-musl", Path::new("/target root"))?;
        assert!(args.contains(&"-Clinker=rust-lld".to_owned()));
        assert!(args.contains(&"-Clink-arg=--sysroot=/target root".to_owned()));
        assert!(args.contains(&"-Clink-self-contained=yes".to_owned()));
        Ok(())
    }

    #[test]
    #[ignore = "requires BENCH_TARGET and builds release binaries"]
    fn cross_compile() -> Result<()> {
        let target = env::var("BENCH_TARGET")?;

        let root = match env::var_os("BENCH_SYSROOT") {
            Some(path) => path.into(),
            None => sysroot::prepare(&target, env::var("BENCH_GLIBC").ok().as_deref())?,
        };

        let path = build("loadgen", "tcp_echo", &target, &root)?;
        let bytes = fs::read(&path)?;
        assert!(bytes.starts_with(b"\x7fELF"));

        let features = env::var("BENCH_SERVER_FEATURES").unwrap_or_default();
        let features: Vec<_> = features.split_whitespace().collect();
        let server = build_with_features("server", "tcp_echo", &target, &root, &features)?;

        assert_ne!(server, path);
        assert!(fs::read(server)?.starts_with(b"\x7fELF"));
        assert!(fs::read(path)? == bytes);
        Ok(())
    }
}
