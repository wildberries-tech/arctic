//! Linux startup samples. Never read socket options inside a timed transfer loop.

use std::fs::File;
use std::mem::offset_of;
use std::os::fd::{AsFd, AsRawFd, FromRawFd, RawFd};
use std::os::unix::fs::FileTypeExt;

use serde_json::{Value, json};
use socket2::{Protocol, SockRef, Socket};

pub fn sample(fd: &impl AsFd) -> Value {
    let socket = SockRef::from(fd);

    let Ok(Some(protocol)) = socket.protocol() else {
        return Value::Null;
    };

    snapshot(&socket, protocol, socket.is_listener().unwrap_or(false))
}

pub fn sample_bound(fd: RawFd, protocol: i32) -> Option<Value> {
    // A descriptor found in /proc can disappear before we use it. Only borrow our own copy.
    // SAFETY: F_DUPFD_CLOEXEC returns a new owned descriptor or -1 for a stale fd.
    let owned = unsafe {
        let copy = libc::fcntl(fd, libc::F_DUPFD_CLOEXEC, 0);

        if copy < 0 {
            return None;
        }

        File::from_raw_fd(copy)
    };

    if !owned.metadata().ok()?.file_type().is_socket() {
        return None;
    }

    let socket = SockRef::from(&owned);
    let expected = Protocol::from(protocol);

    if socket.protocol().ok()? != Some(expected) {
        return None;
    }

    let is_listener = socket.is_listener().ok()?;
    (expected == Protocol::UDP || is_listener).then(|| snapshot(&socket, expected, is_listener))
}

fn snapshot(socket: &Socket, protocol: Protocol, is_listener: bool) -> Value {
    let mut info = json!({
        "SO_RCVBUF": socket.recv_buffer_size().ok(),
        "SO_SNDBUF": socket.send_buffer_size().ok(),
        "SO_REUSEADDR": socket.reuse_address().ok().map(u8::from),
        "SO_REUSEPORT": socket.reuse_port().ok().map(u8::from),
        "SO_BUSY_POLL": socket.busy_poll().ok(),
    });

    if protocol == Protocol::UDP {
        info["sample"] = json!("UDP socket");
        return info;
    }

    if let Ok(name) = socket.tcp_congestion() {
        let name = String::from_utf8_lossy(&name);
        info["TCP_CONGESTION"] = json!(name.trim_end_matches('\0'));
    }

    if is_listener {
        info["sample"] = json!("TCP listener");

        if let Some(backlog) = listen_backlog(socket) {
            info["listen backlog"] = json!(backlog);
        }
    } else {
        info["sample"] = json!("TCP stream");
        info["SO_KEEPALIVE"] = json!(socket.keepalive().ok().map(u8::from));
        info["TCP_NODELAY"] = json!(socket.tcp_nodelay().ok().map(u8::from));
        info["TCP_MAXSEG"] = json!(socket.tcp_mss().ok());
    }

    info
}

fn listen_backlog(socket: &Socket) -> Option<u32> {
    // Linux exposes sk_max_ack_backlog in tcpi_sacked on listening sockets.
    const OFFSET: usize = offset_of!(libc::tcp_info, tcpi_sacked);
    let mut bytes = [0; OFFSET + size_of::<u32>()];
    let mut len = bytes.len() as libc::socklen_t;

    // SAFETY: TCP_INFO writes at most len bytes and retains no pointers.
    let status = unsafe {
        libc::getsockopt(
            socket.as_raw_fd(),
            libc::IPPROTO_TCP,
            libc::TCP_INFO,
            bytes.as_mut_ptr().cast(),
            &mut len,
        )
    };

    if status != 0 || len as usize != bytes.len() {
        return None;
    }

    Some(u32::from_ne_bytes(bytes[OFFSET..].try_into().ok()?))
}

////////////////////////////////////////////////////////////////////////////////

#[cfg(test)]
mod tests {
    use std::io;
    use std::net::{TcpListener, TcpStream, UdpSocket};
    use std::os::fd::AsRawFd;

    use super::{sample, sample_bound};

    #[test]
    fn tcp_samples_preserve_listener_and_stream_fields() -> io::Result<()> {
        let listener = TcpListener::bind("127.0.0.1:0")?;
        let fd = listener.as_raw_fd();
        let info = sample(&listener);
        assert_eq!(info["sample"], "TCP listener");
        assert!(info["listen backlog"].is_number());
        assert_eq!(sample_bound(fd, libc::IPPROTO_TCP), Some(info));
        assert!(sample_bound(fd, libc::IPPROTO_UDP).is_none());

        let stream = TcpStream::connect(listener.local_addr()?)?;
        stream.set_nodelay(true)?;
        let info = sample(&stream);
        assert_eq!(info["sample"], "TCP stream");
        assert_eq!(info["TCP_NODELAY"], 1);
        assert!(info["TCP_MAXSEG"].is_number());
        assert!(info["TCP_CONGESTION"].is_string());
        assert!(sample_bound(stream.as_raw_fd(), libc::IPPROTO_TCP).is_none());
        Ok(())
    }

    #[test]
    fn udp_samples_preserve_numeric_options() -> io::Result<()> {
        let socket = UdpSocket::bind("127.0.0.1:0")?;
        let info = sample(&socket);
        assert_eq!(info["sample"], "UDP socket");
        assert!(info["SO_RCVBUF"].is_number());
        assert!(info["SO_REUSEADDR"].is_number());
        assert!(info.get("TCP_NODELAY").is_none());

        assert_eq!(
            sample_bound(socket.as_raw_fd(), libc::IPPROTO_UDP),
            Some(info)
        );

        Ok(())
    }
}
