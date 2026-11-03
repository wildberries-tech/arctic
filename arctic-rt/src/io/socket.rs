use std::io;
use std::net::SocketAddr;
use std::os::fd::AsRawFd;

use error_stack::{IntoReport, ResultExt};
use socket2::{SockAddr, SockAddrStorage};

use crate::io::traits::SocketDevice;
use crate::io::{SharedFd, traits::Device};
use crate::op::Op;
use crate::{Error, Result};

#[derive(Clone, Debug)]
pub struct Socket {
    fd: SharedFd,
}

impl Socket {
    pub async fn build_tcp(addr: SocketAddr) -> Result<Self> {
        let socket = Self::build(addr, libc::SOCK_STREAM, 0).await?;

        socket
            .set_option(libc::SOL_TCP, libc::TCP_NODELAY, 1, 0)
            .await?;

        Ok(socket)
    }

    pub async fn build_udp(addr: SocketAddr) -> Result<Self> {
        Self::build(addr, libc::SOCK_DGRAM, 0).await
    }

    async fn build(
        addr: SocketAddr,
        socket_type: libc::c_int,
        protocol: libc::c_int,
    ) -> Result<Self> {
        let socket_type = socket_type | libc::SOCK_CLOEXEC;
        let domain = domain(&addr);
        let fd = Op::socket(domain, socket_type, protocol).await??;
        Ok(Self { fd })
    }

    pub async fn bind(&self, addr: SocketAddr) -> Result<()> {
        let addr = socket2::SockAddr::from(addr);
        let code = unsafe {
            libc::bind(
                self.fd.as_raw_fd(),
                addr.as_ptr() as *const _,
                addr.len() as _,
            )
        };

        if code != 0 {
            return Err(Error::from(io::Error::last_os_error())).attach("Bind");
        }

        Ok(())
    }

    pub async fn set_option(
        &self,
        level: libc::c_int,
        name: libc::c_int,
        value: libc::c_int,
        _flags: libc::c_int,
    ) -> Result<()> {
        let value_ptr = (&value) as *const libc::c_int as *const libc::c_void;
        let value_size = size_of::<libc::c_int>() as libc::socklen_t;

        let code =
            unsafe { libc::setsockopt(self.fd.as_raw_fd(), level, name, value_ptr, value_size) };

        if code != 0 {
            return Err(Error::from(io::Error::last_os_error())).attach("Setsockopt");
        }

        Ok(())
    }

    pub async fn listen(&self, backlog_len: libc::c_int) -> Result<()> {
        let code = unsafe { libc::listen(self.fd.as_raw_fd(), backlog_len) };
        if code != 0 {
            return Err(Error::from(io::Error::last_os_error())).attach("Listen");
        }
        Ok(())
    }

    pub async fn connect(&self, addr: SocketAddr) -> Result<()> {
        Op::connect(&self.fd, addr).await?
    }

    pub fn peer_addr(&self) -> Result<SocketAddr> {
        let fd = self.fd.as_raw_fd();
        let mut storage = SockAddrStorage::zeroed();
        let mut len = storage.size_of();

        let ret = unsafe {
            libc::getpeername(fd, &mut storage as *mut _ as *mut libc::sockaddr, &mut len)
        };

        if ret != 0 {
            return Err(Error::from(io::Error::last_os_error())).attach("Getpeername");
        }

        let addr = unsafe { SockAddr::new(storage, len) };

        addr.as_socket()
            .ok_or_else(|| Error::AddressFamilyNotSupported.into_report())
    }

    pub async fn accept(&self) -> Result<(Socket, Option<SocketAddr>)> {
        Op::accept(&self.fd).await?
    }

    pub fn shutdown(&self) {
        let fd = self.fd.as_raw_fd();
        unsafe {
            libc::shutdown(fd, libc::SHUT_RDWR);
        }
    }

    pub fn abort(&self) {
        let fd = self.fd.as_raw_fd();
        let linger = libc::linger {
            l_onoff: 1,
            l_linger: 0,
        };
        unsafe {
            libc::setsockopt(
                fd,
                libc::SOL_SOCKET,
                libc::SO_LINGER,
                (&linger as *const libc::linger).cast(),
                std::mem::size_of_val(&linger) as libc::socklen_t,
            );
            libc::shutdown(fd, libc::SHUT_RDWR);
        }
    }
}

impl From<SharedFd> for Socket {
    fn from(fd: SharedFd) -> Self {
        Socket { fd }
    }
}

impl Device for Socket {
    fn fd(&self) -> &SharedFd {
        &self.fd
    }
}

impl SocketDevice for Socket {
    fn as_socket(&self) -> &Socket {
        self
    }

    fn local_addr(&self) -> Result<SocketAddr> {
        let fd = self.fd.as_raw_fd();
        let mut storage = SockAddrStorage::zeroed();
        let mut len = storage.size_of();

        let ret = unsafe {
            libc::getsockname(fd, &mut storage as *mut _ as *mut libc::sockaddr, &mut len)
        };

        if ret != 0 {
            return Err(Error::from(io::Error::last_os_error())).attach("Getsockname");
        }

        let addr = unsafe { SockAddr::new(storage, len) };

        addr.as_socket()
            .ok_or_else(|| Error::AddressFamilyNotSupported.into_report())
    }
}

fn domain(addr: &SocketAddr) -> libc::c_int {
    match addr {
        SocketAddr::V4(_) => libc::AF_INET,
        SocketAddr::V6(_) => libc::AF_INET6,
    }
}
