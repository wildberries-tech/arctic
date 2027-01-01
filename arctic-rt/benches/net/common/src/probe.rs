use std::collections::{BTreeMap, BTreeSet};
use std::env::consts::ARCH;
use std::ffi::CStr;
use std::net::{IpAddr, UdpSocket};
use std::os::fd::AsRawFd;
use std::path::Path;
use std::{env, fs, io};

use anyhow::{Context, Result};
use nix::ifaddrs::getifaddrs;
use nix::sys::prctl::set_pdeathsig;
use nix::sys::signal::Signal;
use nix::sys::socket::SockaddrStorage;
use nix::unistd::{SysconfVar, sysconf};
use serde::de::DeserializeOwned;
use serde::{Deserialize, Serialize};

use crate::proto::WorkerReport;

const UNKNOWN: &str = "unavailable";
const PREFIX: &str = "--probe=";

type Info = BTreeMap<String, String>;

#[derive(Debug, Serialize, Deserialize)]
pub struct Parameters {
    pub local: Option<IpAddr>,
    pub peers: Vec<IpAddr>,
}

impl Parameters {
    pub fn argument(&self) -> Result<String> {
        Ok(format!("{PREFIX}{}", serde_json::to_string(self)?))
    }
}

#[derive(Debug)]
pub enum Request<T> {
    Run(T),
    Probe(Parameters),
}

impl<T: DeserializeOwned> Request<T> {
    pub fn read() -> Result<Self> {
        // SSH exec replaces the shell. Do not leave a worker holding a port after sshd exits.
        if env::var_os("SSH_CONNECTION").is_some() {
            set_pdeathsig(Signal::SIGKILL)?;
        }

        let arg = env::args_os().nth(1).context("missing worker parameters")?;
        let bytes = arg.as_encoded_bytes();

        match bytes.strip_prefix(PREFIX.as_bytes()) {
            Some(json) => Ok(Self::Probe(serde_json::from_slice(json)?)),
            None => Ok(Self::Run(serde_json::from_slice(bytes)?)),
        }
    }
}

#[derive(Debug, Default, Serialize, Deserialize)]
pub struct Snapshot {
    pub build: Info,
    pub system: Info,
    pub network: Info,
    pub common: Info,
    pub tcp: Info,
    pub udp: Info,
}

pub fn collect(params: Parameters) -> Result<WorkerReport> {
    let snapshot = Snapshot {
        build: Info::from([
            ("rustc".into(), env!("BENCH_RUSTC").into()),
            ("Target".into(), env!("BENCH_TARGET").into()),
            ("Target features".into(), env!("BENCH_CARGO_CFG_TARGET_FEATURE").into()),
            ("Cargo profile".into(), env!("BENCH_PROFILE").into()),
            ("Optimization level".into(), env!("BENCH_OPT_LEVEL").into()),
            ("Debug info enabled".into(), env!("BENCH_DEBUG").into()),
        ]),
        system: system(),
        network: network(params),
        common: sysctls("", "net.core.rmem_default net.core.rmem_max net.core.wmem_default
            net.core.wmem_max net.core.optmem_max net.core.netdev_max_backlog net.core.somaxconn
            net.core.netdev_budget net.core.netdev_budget_usecs net.core.busy_read net.core.busy_poll
            net.core.default_qdisc kernel.io_uring_disabled kernel.io_uring_group
            net.ipv4.ip_local_port_range net.ipv4.ip_local_reserved_ports"),
        tcp: sysctls("net.ipv4.", "tcp_rmem tcp_wmem tcp_mem tcp_moderate_rcvbuf
            tcp_congestion_control tcp_available_congestion_control tcp_max_syn_backlog
            tcp_syncookies tcp_fastopen tcp_fin_timeout tcp_tw_reuse tcp_tw_reuse_delay
            tcp_max_tw_buckets tcp_slow_start_after_idle tcp_notsent_lowat tcp_autocorking
            tcp_window_scaling tcp_timestamps tcp_sack tcp_ecn tcp_keepalive_time
            tcp_keepalive_intvl tcp_keepalive_probes tcp_retries2 tcp_syn_retries tcp_synack_retries"),
        udp: sysctls("net.ipv4.", "udp_mem udp_rmem_min udp_wmem_min udp_l3mdev_accept"),
    };

    Ok(WorkerReport(serde_json::to_value(snapshot)?))
}

fn read(path: impl AsRef<Path>) -> String {
    fs::read_to_string(path)
        .map(|text| text.trim().to_owned())
        .unwrap_or_else(|_| UNKNOWN.into())
}

fn sysctls(prefix: &str, names: &str) -> Info {
    let mut info = Info::new();

    for name in names.split_whitespace() {
        let key = format!("{prefix}{name}");
        let path = key.replace('.', "/");
        info.insert(key, read(format!("/proc/sys/{path}")));
    }

    info
}

fn field<'a>(text: &'a str, name: &str) -> Option<&'a str> {
    text.lines().find_map(|line| {
        let (key, value) = line.split_once(':')?;
        (key.trim() == name).then(|| value.trim())
    })
}

fn system() -> Info {
    let cpu = read("/proc/cpuinfo");
    let status = read("/proc/self/status");
    let memory = read("/proc/meminfo");

    let release =
        fs::read_to_string("/etc/os-release").unwrap_or_else(|_| read("/usr/lib/os-release"));

    let distro = release
        .lines()
        .find_map(|line| line.strip_prefix("PRETTY_NAME="))
        .unwrap_or(UNKNOWN)
        .trim_matches(['"', '\'']);

    let model = field(&cpu, "model name")
        .or_else(|| field(&cpu, "Hardware"))
        .map(str::to_owned)
        .unwrap_or_else(|| {
            let Some(part) = field(&cpu, "CPU part") else {
                return UNKNOWN.into();
            };

            let implementer = field(&cpu, "CPU implementer").unwrap_or(UNKNOWN);
            format!("implementer {implementer}, part {part}")
        });

    let mut info = Info::new();
    info.insert("Distribution".into(), distro.into());
    info.insert("Kernel release".into(), read("/proc/sys/kernel/osrelease"));
    info.insert("Architecture".into(), ARCH.into());

    #[cfg(target_env = "gnu")]
    {
        // SAFETY: glibc returns a static NUL-terminated version string.
        let glibc = unsafe { CStr::from_ptr(libc::gnu_get_libc_version()) };
        info.insert("glibc".into(), glibc.to_string_lossy().into_owned());
    }

    info.insert("CPU model".into(), model);

    if let Ok(Some(page_size)) = sysconf(SysconfVar::PAGE_SIZE) {
        info.insert("Page size (bytes)".into(), page_size.to_string());
    }

    for (key, value) in [
        ("RAM", field(&memory, "MemTotal")),
        ("RAM available at probe", field(&memory, "MemAvailable")),
        ("Swap", field(&memory, "SwapTotal")),
        ("CPU affinity", field(&status, "Cpus_allowed_list")),
        ("Allowed NUMA nodes", field(&status, "Mems_allowed_list")),
    ] {
        info.insert(key.into(), value.unwrap_or(UNKNOWN).into());
    }

    info.insert(
        "Online NUMA nodes".into(),
        read("/sys/devices/system/node/online"),
    );

    topology(&mut info, &cpu);
    let limits = read("/proc/self/limits");

    for (name, unit) in [("Max open files", "files"), ("Max locked memory", "bytes")] {
        let values = limits.lines().find_map(|line| {
            let mut fields = line.strip_prefix(name)?.split_whitespace();
            Some(format!("{} / {}", fields.next()?, fields.next()?))
        });

        info.insert(
            format!("{name} (soft / hard, {unit})"),
            values.unwrap_or_else(|| UNKNOWN.into()),
        );
    }

    let groups = read("/proc/self/cgroup");
    let group = groups.lines().find_map(|line| line.strip_prefix("0::/"));

    if let Some(group) = group.filter(|path| !path.contains("..")) {
        let root = Path::new("/sys/fs/cgroup").join(group);

        for (name, label) in [
            ("cpu.max", "CPU quota and period (µs)"),
            ("cpuset.cpus.effective", "effective CPUs"),
            ("cpuset.mems.effective", "effective NUMA nodes"),
            ("memory.max", "memory limit (bytes)"),
            ("pids.max", "task limit"),
        ] {
            info.insert(format!("Cgroup {label}"), read(root.join(name)));
        }
    }

    info
}

fn topology(info: &mut Info, cpu: &str) {
    let ids = cpu
        .lines()
        .filter_map(|line| field(line, "processor")?.parse::<usize>().ok());

    let mut count = 0;
    let mut cores = BTreeSet::new();
    let mut packages = BTreeSet::new();
    let mut governors = BTreeSet::new();

    for id in ids {
        let base = format!("/sys/devices/system/cpu/cpu{id}");
        count += 1;
        cores.insert(read(format!("{base}/topology/thread_siblings_list")));
        packages.insert(read(format!("{base}/topology/physical_package_id")));
        governors.insert(read(format!("{base}/cpufreq/scaling_governor")));
    }

    for (name, set) in [("Physical cores", cores), ("CPU packages", packages)] {
        let value = if set.is_empty() || set.contains(UNKNOWN) || set.contains("-1") {
            UNKNOWN.into()
        } else {
            set.len().to_string()
        };

        info.insert(name.into(), value);
    }

    let logical = if count == 0 {
        UNKNOWN.into()
    } else {
        count.to_string()
    };

    info.insert("Online logical CPUs".into(), logical);
    governors.remove(UNKNOWN);

    info.insert(
        "CPU governors".into(),
        list(governors.iter().map(String::as_str)),
    );
}

fn list<'a>(items: impl Iterator<Item = &'a str>) -> String {
    let value = items.collect::<Vec<_>>().join(", ");

    if value.is_empty() {
        UNKNOWN.into()
    } else {
        value
    }
}

fn interface_ip(address: &SockaddrStorage) -> Option<IpAddr> {
    if let Some(v4) = address.as_sockaddr_in() {
        return Some(IpAddr::V4(v4.ip()));
    }

    address.as_sockaddr_in6().map(|v6| IpAddr::V6(v6.ip()))
}

fn addresses() -> BTreeMap<IpAddr, String> {
    let Ok(interfaces) = getifaddrs() else {
        return BTreeMap::new();
    };

    interfaces
        .filter_map(|interface| {
            let ip = interface_ip(interface.address.as_ref()?)?;
            Some((ip, interface.interface_name))
        })
        .collect()
}

fn source(peer: IpAddr) -> io::Result<IpAddr> {
    // UDP connect asks the kernel to select a source without transmitting data.
    let socket = UdpSocket::bind(if peer.is_ipv4() {
        "0.0.0.0:0"
    } else {
        "[::]:0"
    })?;

    socket.connect((peer, 9))?;
    Ok(socket.local_addr()?.ip())
}

fn nic_settings(name: &str, info: &mut Info) {
    // Linux UAPI from linux/ethtool.h. These read-only queries use ethtool_value
    // (two u32s) or ethtool_ringparam (nine u32s). No external utility is needed.
    const GET_RING: u32 = 0x10;
    let socket = UdpSocket::bind("0.0.0.0:0").ok();

    let query = |command: u32| {
        let fd = socket.as_ref()?.as_raw_fd();
        let mut words = [0u32; 9];
        words[0] = command;

        let mut request = libc::ifreq {
            ifr_name: [0; libc::IFNAMSIZ],
            ifr_ifru: libc::__c_anonymous_ifr_ifru {
                ifru_data: words.as_mut_ptr().cast(),
            },
        };

        if name.len() >= request.ifr_name.len() {
            return None;
        }

        for (dst, byte) in request.ifr_name.iter_mut().zip(name.bytes()) {
            *dst = byte as libc::c_char;
        }

        // SAFETY: Both request and words stay live for the synchronous ioctl. The
        // fixed commands below never read or write more than nine aligned u32s.
        let result = unsafe { libc::ioctl(fd, libc::SIOCETHTOOL, &mut request) };
        (result == 0).then_some(words)
    };

    let features = [
        ("RX checksum", 0x14),
        ("TX checksum", 0x16),
        ("scatter-gather", 0x18),
        ("TSO", 0x1e),
        ("GSO", 0x23),
        ("GRO", 0x2b),
    ];

    for (feature, cmd) in features {
        let state = match query(cmd) {
            Some(words) if words[1] != 0 => "on",
            Some(_) => "off",
            None => UNKNOWN,
        };

        info.insert(format!("{name} {feature}"), state.into());
    }

    let ring = query(GET_RING);

    for (direction, index) in [("RX", 5), ("TX", 8)] {
        let entries = ring
            .map(|r| r[index].to_string())
            .unwrap_or_else(|| UNKNOWN.into());

        info.insert(format!("{name} {direction} ring entries"), entries);
    }
}

fn network(params: Parameters) -> Info {
    let addresses = addresses();

    let interface = |ip: IpAddr| {
        if ip.is_loopback() {
            Some("lo")
        } else {
            addresses.get(&ip).map(String::as_str)
        }
    };

    let local = params
        .local
        .filter(|ip| !ip.is_unspecified())
        .and_then(interface);

    let mut names = BTreeSet::new();

    for peer in params.peers {
        // Even a non-loopback address on this host is reached over loopback.
        if peer.is_loopback() || addresses.contains_key(&peer) {
            names.insert("lo");
            continue;
        }

        names.extend(local);
        names.extend(source(peer).ok().and_then(interface));
    }

    if names.is_empty() {
        names.extend(local);
    }

    let mut info = Info::new();

    if let Some(ip) = params.local {
        info.insert("Configured data IP".into(), ip.to_string());
    }

    info.insert("Interface".into(), list(names.iter().copied()));

    for name in names {
        nic_settings(name, &mut info);
        let base = Path::new("/sys/class/net").join(name);

        let driver = fs::read_link(base.join("device/driver"))
            .ok()
            .and_then(|path| path.file_name()?.to_str().map(str::to_owned));

        info.insert(
            format!("{name} driver"),
            driver.unwrap_or_else(|| UNKNOWN.into()),
        );

        for (key, file) in [
            ("MTU (bytes)", "mtu"),
            ("Operational state", "operstate"),
            ("PCI bus address", "device/uevent"),
            ("Link speed (Mb/s)", "speed"),
            ("Duplex", "duplex"),
            ("NUMA node", "device/numa_node"),
            ("PCI vendor ID", "device/vendor"),
            ("PCI device ID", "device/device"),
            ("TX queue length (packets)", "tx_queue_len"),
        ] {
            let mut value = read(base.join(file));

            if file == "device/uevent" {
                value = value
                    .lines()
                    .find_map(|line| line.strip_prefix("PCI_SLOT_NAME="))
                    .unwrap_or(UNKNOWN)
                    .to_owned();
            }

            let value = if value == "-1" { UNKNOWN.into() } else { value };
            info.insert(format!("{name} {key}"), value);
        }

        for direction in ["rx", "tx"] {
            let prefix = format!("{direction}-");

            let count = fs::read_dir(base.join("queues")).map(|entries| {
                entries
                    .flatten()
                    .filter(|e| e.file_name().to_string_lossy().starts_with(&prefix))
                    .count()
                    .to_string()
            });

            info.insert(
                format!("{name} {direction} queues"),
                count.unwrap_or_else(|_| UNKNOWN.into()),
            );
        }
    }

    info
}

////////////////////////////////////////////////////////////////////////////////

#[cfg(test)]
mod tests {
    use std::net::{Ipv4Addr, SocketAddr};

    use anyhow::Result;
    use nix::sys::socket::SockaddrStorage;
    use test_case::test_case;

    use super::{Parameters, UNKNOWN, field, interface_ip, network, sysctls};

    #[test_case("192.0.2.17:0"; "IPv4")]
    #[test_case("[2001:db8::17]:0"; "IPv6")]
    fn extracts_interface_ip(input: &str) -> Result<()> {
        let address: SocketAddr = input.parse()?;
        let storage = SockaddrStorage::from(address);
        assert_eq!(interface_ip(&storage), Some(address.ip()));
        Ok(())
    }

    #[test]
    fn missing_kernel_values_are_not_zero() {
        let info = sysctls("net.core.", "nonexistent_benchmark_setting");
        assert_eq!(info["net.core.nonexistent_benchmark_setting"], UNKNOWN);
    }

    #[test]
    fn proc_fields_use_exact_names() {
        let sample = "MemFree: 4 kB\nMemTotal: 8 kB\n";
        assert_eq!(field(sample, "MemTotal"), Some("8 kB"));
        assert_eq!(field(sample, "Mem"), None);
    }

    #[test]
    fn loopback_route_without_configured_source() {
        let params = Parameters {
            local: None,
            peers: vec![Ipv4Addr::LOCALHOST.into()],
        };

        let info = network(params);
        assert_eq!(info["Interface"], "lo");
        assert!(info.contains_key("lo GRO"));
    }
}
