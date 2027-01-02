use std::str;

use anyhow::{Context, Result, bail, ensure};
use arctic_rt_bench_support::runtimes::tokio::io::AsyncReadExt;
use object::elf::{self, FileHeader32, FileHeader64};
use object::read::elf::{FileHeader, ProgramHeader};
use object::{Endianness, FileKind};
use openssh_sftp_client::Sftp;
use openssh_sftp_client::file::TokioCompatFile;

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Libc {
    Glibc,
    Musl,
}

/// Linux userspace ABI and distribution metadata for selecting a local sysroot.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct BuildTarget {
    pub triple: String,
    pub arch: &'static str,
    pub libc: Libc,
    /// The loader banner is not present on all distributions.
    pub libc_version: Option<String>,
    pub kernel_release: String,
    pub distro: Option<String>,
    pub version_id: Option<String>,
    pub codename: Option<String>,
}

impl BuildTarget {
    pub(crate) async fn detect(sftp: &Sftp) -> Result<Self> {
        let os = text(sftp, "/proc/sys/kernel/ostype").await?;
        ensure!(os == "Linux", "unsupported remote OS {os:?}");
        let kernel_release = text(sftp, "/proc/sys/kernel/osrelease").await?;

        let release = match text(sftp, "/etc/os-release").await {
            Ok(data) => data,
            Err(_) => text(sftp, "/usr/lib/os-release").await.unwrap_or_default(),
        };

        let (arch, libc, loader) = userspace(sftp).await?;

        let abi = match libc {
            Libc::Glibc => "gnu",
            Libc::Musl => "musl",
        };

        let libc_version = if libc == Libc::Glibc {
            read(sftp, &loader, 1024 * 1024)
                .await
                .ok()
                .and_then(|bytes| glibc_version(&bytes))
        } else {
            None
        };

        Ok(Self {
            triple: format!("{arch}-unknown-linux-{abi}"),
            arch,
            libc,
            libc_version,
            kernel_release,
            distro: field(&release, "ID"),
            version_id: field(&release, "VERSION_ID"),
            codename: field(&release, "VERSION_CODENAME"),
        })
    }
}

// The kernel can run a different userspace ABI. Inspect the actual interpreter rather
// than guessing from the distro or the presence of compatibility libraries.
async fn userspace(sftp: &Sftp) -> Result<(&'static str, Libc, String)> {
    let mut failures = Vec::new();

    for path in ["/bin/sh", "/usr/bin/env", "/proc/self/exe"] {
        let probe = read(sftp, path, 65536)
            .await
            .and_then(|data| elf_abi(&data));

        match probe {
            Ok(abi) => return Ok(abi),
            Err(error) => failures.push(format!("{path}: {error:#}")),
        }
    }

    bail!(
        "cannot determine Linux userspace ABI: {}",
        failures.join(", ")
    )
}

async fn read(sftp: &Sftp, path: &str, limit: u64) -> Result<Vec<u8>> {
    let file = sftp
        .open(path)
        .await
        .with_context(|| format!("opening {path}"))?;

    let mut data = Vec::new();

    std::pin::pin!(TokioCompatFile::new(file))
        .take(limit)
        .read_to_end(&mut data)
        .await
        .with_context(|| format!("reading {path}"))?;

    Ok(data)
}

async fn text(sftp: &Sftp, path: &str) -> Result<String> {
    let bytes = read(sftp, path, 65536).await?;
    Ok(str::from_utf8(&bytes)?.trim().to_owned())
}

fn field(release: &str, name: &str) -> Option<String> {
    release.lines().rev().find_map(|line| {
        let (key, value) = line.trim().split_once('=')?;
        let value = value.trim_matches(['\'', '"']);
        (key == name && !value.is_empty()).then(|| value.to_owned())
    })
}

fn glibc_version(data: &[u8]) -> Option<String> {
    let marker = b"release version ";
    let start = data.windows(marker.len()).position(|word| word == marker)? + marker.len();

    let end = data[start..]
        .iter()
        .position(|b| !b.is_ascii_digit() && *b != b'.')?;

    let version = str::from_utf8(&data[start..start + end])
        .ok()?
        .trim_end_matches('.');

    let (major, minor) = version.split_once('.')?;
    major.parse::<u16>().ok()?;
    minor.parse::<u16>().ok()?;
    Some(version.to_owned())
}

fn elf_abi(data: &[u8]) -> Result<(&'static str, Libc, String)> {
    match FileKind::parse(data)? {
        FileKind::Elf32 => parse::<FileHeader32<Endianness>>(data),
        FileKind::Elf64 => parse::<FileHeader64<Endianness>>(data),
        _ => bail!("expected an ELF executable"),
    }
}

fn parse<H: FileHeader>(data: &[u8]) -> Result<(&'static str, Libc, String)> {
    let header = H::parse(data)?;
    let endian = header.endian()?;
    let machine = header.e_machine(endian);

    let arch = match (machine, header.is_class_64(), header.is_little_endian()) {
        (elf::EM_X86_64, true, true) => "x86_64",
        (elf::EM_AARCH64, true, true) => "aarch64",
        (elf::EM_RISCV, true, true)
            if header.e_flags(endian).riscv_float_abi() == elf::EF_RISCV_FLOAT_ABI_DOUBLE =>
        {
            "riscv64gc"
        }
        (elf::EM_S390, true, false) => "s390x",
        (elf::EM_PPC64, true, true) => "powerpc64le",
        (elf::EM_386, false, true) => "i686",
        _ => bail!("unsupported ELF architecture or byte order for {machine:?}"),
    };

    let segments = header.program_headers(endian, data)?;

    for segment in segments {
        let Some(bytes) = segment.interpreter(endian, data)? else {
            continue;
        };

        let loader = str::from_utf8(bytes)?;

        let (dir, name) = loader
            .rsplit_once('/')
            .context("missing interpreter directory")?;

        ensure!(
            dir.starts_with('/') && !dir.contains(".."),
            "invalid interpreter path"
        );

        let libc = if name.starts_with("ld-musl-") {
            Libc::Musl
        } else if name.starts_with("ld-linux") || name.starts_with("ld64.so.") {
            Libc::Glibc
        } else {
            bail!("unsupported ELF interpreter {loader}");
        };

        return Ok((arch, libc, loader.to_owned()));
    }

    bail!("no ELF interpreter in static executable")
}

////////////////////////////////////////////////////////////////////////////////

#[cfg(test)]
mod tests {
    use anyhow::Result;
    use test_case::test_case;

    use super::{Libc, elf_abi, field, glibc_version};

    // An ELF64 header and a single PT_INTERP entry, without a section table.
    fn executable(machine: u16, loader: &str) -> Vec<u8> {
        let mut bytes = vec![0; 120];
        bytes[..7].copy_from_slice(b"\x7fELF\x02\x01\x01");
        bytes[18..20].copy_from_slice(&machine.to_le_bytes());
        bytes[32] = 64;
        bytes[52] = 64;
        bytes[54] = 56;
        bytes[56] = 1;
        bytes[64] = 3;
        bytes[72] = 120;
        bytes[96] = (loader.len() + 1) as u8;
        bytes.extend_from_slice(loader.as_bytes());
        bytes.push(0);
        bytes
    }

    #[test_case(62, "/lib64/ld-linux-x86-64.so.2", "x86_64", Libc::Glibc)]
    #[test_case(183, "/lib/ld-linux-aarch64.so.1", "aarch64", Libc::Glibc)]
    #[test_case(183, "/lib/ld-musl-aarch64.so.1", "aarch64", Libc::Musl)]
    fn detects_userspace(machine: u16, path: &str, arch: &str, libc: Libc) -> Result<()> {
        let bytes = executable(machine, path);
        assert_eq!(elf_abi(&bytes)?, (arch, libc, path.to_owned()));
        Ok(())
    }

    #[test]
    fn rejects_unknown_or_missing_abi() {
        let mut bytes = executable(62, "/lib64/ld-linux-x86-64.so.2");
        assert!(elf_abi(&bytes[..80]).is_err());
        bytes[56] = 0;
        assert!(elf_abi(&bytes).is_err());
        assert!(elf_abi(&executable(62, "/lib/ld-other.so")).is_err());
        assert!(elf_abi(&executable(0, "/lib/ld-musl-arm.so.1")).is_err());
    }

    #[test]
    fn reads_distribution_and_loader_versions() {
        let release = "ID=debian\nVERSION_ID=\"12\"\nVERSION_CODENAME='bookworm'\n";
        assert_eq!(field(release, "ID").as_deref(), Some("debian"));
        assert_eq!(field(release, "VERSION_ID").as_deref(), Some("12"));

        assert_eq!(
            field(release, "VERSION_CODENAME").as_deref(),
            Some("bookworm")
        );

        assert_eq!(field(release, "ID_LIKE"), None);

        let banner = b"\xffld.so (Debian GLIBC 2.36-9) stable release version 2.36.\n";
        assert_eq!(glibc_version(banner).as_deref(), Some("2.36"));
        assert_eq!(glibc_version(b"GLIBC_2.34\0"), None);
    }
}
