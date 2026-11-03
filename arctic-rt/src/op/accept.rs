use std::mem;
use std::net::SocketAddr;
use std::os::fd::{AsRawFd, FromRawFd, OwnedFd, RawFd};
use std::os::unix::net::SocketAddr as UnixSocketAddr;

use error_stack::{Report, ResultExt};
use socket2::SockAddr;

use crate::io::unix_socket::UnixSocket;
use crate::io::{SharedFd, socket::Socket};
use crate::op::{CqeResult, Op, Operation};
use crate::{Error, Result};

pub struct Accept {
    fd: SharedFd,
    socketaddr: Box<(libc::sockaddr_storage, libc::socklen_t)>,
}

impl Operation for Accept {
    type Output = Result<(Socket, Option<SocketAddr>)>;

    fn sqe(&mut self) -> io_uring::squeue::Entry {
        use io_uring::{opcode, types};

        opcode::Accept::new(
            types::Fd(self.fd.as_raw_fd()),
            &mut self.socketaddr.0 as *mut _ as *mut _,
            &mut self.socketaddr.1,
        )
        .build()
    }

    fn complete(self, cqe: CqeResult) -> Self::Output {
        let (result, _) = cqe.into_parts();
        let fd = result.map_err(Error::from).attach("Accept")? as RawFd;
        // SAFETY: successful accept returns a valid fd
        let fd = SharedFd::from(unsafe { OwnedFd::from_raw_fd(fd as RawFd) });
        let socket = Socket::from(fd);

        let mut address = socket2::SockAddrStorage::zeroed();
        let libc_address = unsafe { address.view_as::<libc::sockaddr_storage>() };
        self.socketaddr.0.clone_into(libc_address);

        let address = unsafe { SockAddr::new(address, size_of::<libc::sockaddr_storage>() as u32) };
        Ok((socket, address.as_socket()))
    }

    fn error(self, err: Report<Error>) -> Self::Output {
        Err(err)
    }
}

impl Op<Accept> {
    pub fn accept(fd: &SharedFd) -> Self {
        let socketaddr = Box::new((
            unsafe { mem::zeroed() },
            mem::size_of::<libc::sockaddr_storage>() as libc::socklen_t,
        ));

        Op::submit(Accept {
            fd: fd.clone(),
            socketaddr,
        })
    }
}

pub struct AcceptUnix {
    fd: SharedFd,
    socketaddr: Box<(libc::sockaddr_storage, libc::socklen_t)>,
}

impl Operation for AcceptUnix {
    type Output = Result<(UnixSocket, Option<UnixSocketAddr>)>;

    fn sqe(&mut self) -> io_uring::squeue::Entry {
        use io_uring::{opcode, types};

        opcode::Accept::new(
            types::Fd(self.fd.as_raw_fd()),
            &mut self.socketaddr.0 as *mut _ as *mut _,
            &mut self.socketaddr.1,
        )
        .build()
    }

    fn complete(self, cqe: CqeResult) -> Self::Output {
        let (result, _) = cqe.into_parts();
        let fd = result.map_err(Error::from).attach("Accept")? as RawFd;
        // SAFETY: successful accept returns a valid fd
        let fd = SharedFd::from(unsafe { OwnedFd::from_raw_fd(fd as RawFd) });
        let socket = UnixSocket::new(fd);

        let mut address = socket2::SockAddrStorage::zeroed();
        let libc_address = unsafe { address.view_as::<libc::sockaddr_storage>() };
        self.socketaddr.0.clone_into(libc_address);

        let address = unsafe { SockAddr::new(address, size_of::<libc::sockaddr_storage>() as u32) };
        Ok((socket, address.as_unix()))
    }

    fn error(self, err: Report<Error>) -> Self::Output {
        Err(err)
    }
}

impl Op<AcceptUnix> {
    pub fn accept_unix(fd: &SharedFd) -> Self {
        let socketaddr = Box::new((
            unsafe { mem::zeroed() },
            mem::size_of::<libc::sockaddr_storage>() as libc::socklen_t,
        ));

        Op::submit(AcceptUnix {
            fd: fd.clone(),
            socketaddr,
        })
    }
}
