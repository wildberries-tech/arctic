//! TCP listeners and connected byte streams.
//!
//! # Echo one connection
//!
//! Connect with `nc 127.0.0.1 8080`. A single receive may contain part of a
//! message or several messages. Send each chunk in full before reusing the
//! buffer. A zero-byte receive means the peer has closed its write side.
//!
//! ```no_run
//! use std::io::ErrorKind;
//!
//! use arctic_rt::Result;
//! use arctic_rt::buffer::SliceTrait;
//! use arctic_rt::io::TcpListener;
//! use arctic_rt::io::traits::Device;
//! use arctic_rt::op::Op;
//!
//! fn main() -> Result<()> {
//!     arctic_rt::block_on(async {
//!         let listener = TcpListener::bind(([127, 0, 0, 1], 8080).into(), 128).await?;
//!         let (stream, _) = listener.accept().await?;
//!         let mut buffer = vec![0; 8192];
//!
//!         loop {
//!             let (result, received) = Op::recv(stream.fd(), buffer, 0).await?;
//!             let len = result?;
//!
//!             if len == 0 {
//!                 return Ok(());
//!             }
//!
//!             let mut pending = received.slice(..len)?;
//!
//!             while !pending.is_empty() {
//!                 let (result, chunk) = Op::send(stream.fd(), pending, libc::MSG_NOSIGNAL).await?;
//!                 let sent = result?;
//!
//!                 if sent == 0 {
//!                     return Err(std::io::Error::from(ErrorKind::WriteZero).into());
//!                 }
//!
//!                 pending = chunk.slice(sent..)?;
//!             }
//!
//!             buffer = pending.into_inner();
//!         }
//!     })?
//! }
//! ```
//!
//! To serve multiple clients, keep accepting connections and move each
//! [`TcpStream`] into a separate task with [`crate::spawn`].

use std::io;
use std::net::SocketAddr;
use std::os::fd::OwnedFd;

use crate::io::SharedFd;
use crate::io::socket::Socket;
use crate::io::traits::{Device, SocketDevice};

#[derive(Debug)]
pub struct TcpStream {
    socket: Socket,
}

impl TcpStream {
    pub async fn connect(address: SocketAddr) -> io::Result<Self> {
        let socket = Socket::build_tcp(address).await?;
        socket.connect(address).await?;

        Ok(TcpStream { socket })
    }
}

impl Device for TcpStream {
    fn fd(&self) -> &SharedFd {
        self.socket.fd()
    }
}

impl From<OwnedFd> for TcpStream {
    fn from(fd: OwnedFd) -> Self {
        let socket = Socket::from(SharedFd::from(fd));
        Self { socket }
    }
}

impl SocketDevice for TcpStream {
    fn as_socket(&self) -> &Socket {
        &self.socket
    }
}

impl From<SharedFd> for TcpStream {
    fn from(fd: SharedFd) -> Self {
        let socket = Socket::from(fd);
        Self { socket }
    }
}

pub struct TcpListener {
    socket: Socket,
}

impl TcpListener {
    pub async fn bind(addr: SocketAddr, backlog_len: usize) -> io::Result<Self> {
        let socket = Socket::build_tcp(addr).await?;

        socket
            .set_option(libc::SOL_SOCKET, libc::SO_REUSEADDR, 1, 0)
            .await?;

        socket
            .set_option(libc::SOL_SOCKET, libc::SO_REUSEPORT, 1, 0)
            .await?;

        socket.bind_blocking(addr)?;
        socket.listen(backlog_len as libc::c_int).await?;
        Ok(TcpListener { socket })
    }

    pub async fn accept(&self) -> io::Result<(TcpStream, SocketAddr)> {
        let (socket, addr) = self.socket.accept().await?;
        let addr = addr.ok_or_else(|| {
            io::Error::new(
                io::ErrorKind::InvalidInput,
                "TCP accept returned a non-IP peer address",
            )
        })?;
        Ok((TcpStream { socket }, addr))
    }

    pub fn local_addr(&self) -> io::Result<SocketAddr> {
        self.socket.local_addr()
    }
}
