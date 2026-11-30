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
