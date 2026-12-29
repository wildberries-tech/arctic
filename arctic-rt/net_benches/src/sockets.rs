//! Linux startup samples. Never read socket options inside a timed transfer loop.

use std::fs;
use std::os::fd::{AsRawFd, RawFd};

use serde_json::{Value, json};

fn option(fd: RawFd, level: i32, key: i32, buffer: &mut [u8]) -> Option<usize> {
    let mut len = buffer.len() as libc::socklen_t;

    // SAFETY: getsockopt writes at most len bytes into the supplied buffer.
    let status = unsafe { libc::getsockopt(fd, level, key, buffer.as_mut_ptr().cast(), &mut len) };

    (status == 0).then_some(len as usize)
}

fn integer(fd: RawFd, level: i32, key: i32) -> Option<i32> {
    let mut bytes = [0; 4];
    let len = option(fd, level, key, &mut bytes)?;
    (len == bytes.len()).then(|| i32::from_ne_bytes(bytes))
}

fn sample(fd: RawFd, protocol: i32, is_listener: bool) -> Value {
    let mut info = json!({});

    for (name, key) in [
        ("SO_RCVBUF", libc::SO_RCVBUF),
        ("SO_SNDBUF", libc::SO_SNDBUF),
        ("SO_REUSEADDR", libc::SO_REUSEADDR),
        ("SO_REUSEPORT", libc::SO_REUSEPORT),
        ("SO_BUSY_POLL", libc::SO_BUSY_POLL),
    ] {
        info[name] = json!(integer(fd, libc::SOL_SOCKET, key));
    }

    if protocol == libc::IPPROTO_UDP {
        info["sample"] = json!("UDP socket");
        return info;
    }

    let mut name = [0; 32];

    if option(fd, libc::IPPROTO_TCP, libc::TCP_CONGESTION, &mut name).is_some() {
        let len = name.iter().position(|&b| b == 0).unwrap_or(name.len());
        info["TCP_CONGESTION"] = json!(String::from_utf8_lossy(&name[..len]));
    }

    if is_listener {
        info["sample"] = json!("TCP listener");
        // On listening sockets Linux exposes sk_max_ack_backlog in tcpi_sacked.
        let offset = std::mem::offset_of!(libc::tcp_info, tcpi_sacked);
        let mut bytes = [0; size_of::<libc::tcp_info>()];
        let len = option(fd, libc::IPPROTO_TCP, libc::TCP_INFO, &mut bytes).unwrap_or(0);

        if len >= offset + 4 {
            let mut backlog = [0; 4];
            backlog.copy_from_slice(&bytes[offset..offset + 4]);
            info["listen backlog"] = json!(u32::from_ne_bytes(backlog));
        }
    } else {
        info["sample"] = json!("TCP stream");
        info["SO_KEEPALIVE"] = json!(integer(fd, libc::SOL_SOCKET, libc::SO_KEEPALIVE));
        info["TCP_NODELAY"] = json!(integer(fd, libc::IPPROTO_TCP, libc::TCP_NODELAY));
        info["TCP_MAXSEG"] = json!(integer(fd, libc::IPPROTO_TCP, libc::TCP_MAXSEG));
    }

    info
}

pub fn client(socket: &impl AsRawFd, protocol: i32) -> Value {
    sample(socket.as_raw_fd(), protocol, false)
}

pub fn bound(protocol: i32) -> Value {
    // Runtime wrappers do not all expose their listener fd. Before READY there is at least one
    // benchmark socket. Sample one representative descriptor. Ignore unrelated executor descriptors.
    let Ok(entries) = fs::read_dir("/proc/self/fd") else {
        return Value::Null;
    };

    let descriptors = entries
        .flatten()
        .filter_map(|entry| entry.file_name().to_str()?.parse().ok());

    for fd in descriptors {
        if integer(fd, libc::SOL_SOCKET, libc::SO_PROTOCOL) != Some(protocol) {
            continue;
        }

        let is_listener = integer(fd, libc::SOL_SOCKET, libc::SO_ACCEPTCONN) == Some(1);

        if protocol == libc::IPPROTO_UDP || is_listener {
            return sample(fd, protocol, is_listener);
        }
    }

    Value::Null
}
