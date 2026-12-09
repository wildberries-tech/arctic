use std::io;
use std::net::SocketAddr;
use std::os::fd::AsRawFd;
use std::os::unix::net::SocketAddr as UnixSocketAddr;

use io_uring::{opcode, squeue::Entry as Sqe, types};
use socket2::{SockAddr, SockAddrStorage};

use crate::io::unix_socket::UnixSocket;
use crate::io::{SharedFd, socket::Socket};
use crate::op::{CqeResult, Op, Operation, Submission};

struct AcceptAddress {
    buffer: Vec<(SockAddrStorage, libc::socklen_t)>,
}

impl AcceptAddress {
    fn new() -> Self {
        let storage = SockAddrStorage::zeroed();
        let len = storage.size_of();
        Self {
            buffer: vec![(storage, len)],
        }
    }

    fn sqe(&mut self, fd: &SharedFd) -> Sqe {
        let buffer = self.buffer.as_mut_ptr();
        // SAFETY: The vector has one element and retains its allocation across moves.
        // Rust accesses the element only after the final CQE.
        let (address, len) = unsafe { (&raw mut (*buffer).0, &raw mut (*buffer).1) };
        opcode::Accept::new(types::Fd(fd.as_raw_fd()), address.cast(), len).build()
    }

    fn into_sockaddr(mut self) -> Option<SockAddr> {
        let (storage, len) = self.buffer.pop().expect("accept address buffer");
        if !(size_of::<libc::sa_family_t>() as libc::socklen_t..=storage.size_of()).contains(&len) {
            return None;
        }

        // SAFETY: Successful accept initialized the address and reported its length.
        Some(unsafe { SockAddr::new(storage, len) })
    }
}

pub struct Accept {
    fd: SharedFd,
    address: AcceptAddress,
}

impl Operation for Accept {
    type Output = io::Result<(Socket, Option<SocketAddr>)>;

    fn sqe(&mut self) -> Sqe {
        self.address.sqe(&self.fd)
    }

    fn submission(&mut self) -> Submission {
        // SAFETY: a successful non-direct accept transfers a new socket descriptor.
        unsafe { Submission::fd(self.sqe()) }
    }

    fn complete(self, cqe: CqeResult) -> Self::Output {
        let fd = SharedFd::from(cqe.try_into_fd()?);
        let address = self
            .address
            .into_sockaddr()
            .and_then(|addr| addr.as_socket());
        Ok((Socket::from(fd), address))
    }

    fn error(self, err: io::Error) -> Self::Output {
        Err(err)
    }
}

impl Op<Accept> {
    pub fn accept(fd: &SharedFd) -> Self {
        Op::submit(Accept {
            fd: fd.clone(),
            address: AcceptAddress::new(),
        })
    }
}

pub struct AcceptUnix {
    fd: SharedFd,
    address: AcceptAddress,
}

impl Operation for AcceptUnix {
    type Output = io::Result<(UnixSocket, Option<UnixSocketAddr>)>;

    fn sqe(&mut self) -> Sqe {
        self.address.sqe(&self.fd)
    }

    fn submission(&mut self) -> Submission {
        // SAFETY: a successful non-direct accept transfers a new socket descriptor.
        unsafe { Submission::fd(self.sqe()) }
    }

    fn complete(self, cqe: CqeResult) -> Self::Output {
        let fd = SharedFd::from(cqe.try_into_fd()?);
        let address = self.address.into_sockaddr().and_then(|addr| addr.as_unix());
        Ok((UnixSocket::new(fd), address))
    }

    fn error(self, err: io::Error) -> Self::Output {
        Err(err)
    }
}

impl Op<AcceptUnix> {
    pub fn accept_unix(fd: &SharedFd) -> Self {
        Op::submit(AcceptUnix {
            fd: fd.clone(),
            address: AcceptAddress::new(),
        })
    }
}
