use std::net::SocketAddr;
use std::os::fd::OwnedFd;

use error_stack::ResultExt;

use crate::io::SharedFd;
use crate::io::socket::Socket;
use crate::io::traits::{Device, SocketDevice};
use crate::{Error, Result};

#[derive(Debug)]
pub struct TcpStream {
    socket: Socket,
}

impl TcpStream {
    pub async fn connect(address: SocketAddr) -> Result<Self> {
        let socket = Socket::build_tcp(address)
            .await
            .attach_with(|| format!("Build TCP socket {address}"))?;

        socket
            .connect(address)
            .await
            .attach_with(|| format!("Connect to tcp://{address}"))?;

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
    pub async fn bind(addr: SocketAddr, backlog_len: usize) -> Result<Self> {
        let socket = Socket::build_tcp(addr).await?;

        socket
            .set_option(libc::SOL_SOCKET, libc::SO_REUSEADDR, 1, 0)
            .await?;

        socket
            .set_option(libc::SOL_SOCKET, libc::SO_REUSEPORT, 1, 0)
            .await?;

        socket.bind(addr).await?;
        socket.listen(backlog_len as libc::c_int).await?;
        Ok(TcpListener { socket })
    }

    pub async fn accept(&self) -> Result<(TcpStream, SocketAddr)> {
        let (socket, addr) = self.socket.accept().await?;
        let addr = addr.ok_or(Error::AddressFamilyNotSupported)?;
        Ok((TcpStream { socket }, addr))
    }

    pub fn local_addr(&self) -> Result<SocketAddr> {
        self.socket.local_addr()
    }
}
