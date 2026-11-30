use std::io;
use std::os::fd::{FromRawFd, OwnedFd, RawFd};

use io_uring::squeue::Entry as Sqe;

use crate::io::SharedFd;
use crate::op::{CqeResult, Op, Operation};

/// Create a socket via io_uring (IORING_OP_SOCKET).
pub struct Socket {
    domain: i32,
    socket_type: i32,
    protocol: i32,
}

impl Operation for Socket {
    type Output = io::Result<SharedFd>;

    fn sqe(&mut self) -> Sqe {
        io_uring::opcode::Socket::new(self.domain, self.socket_type, self.protocol).build()
    }

    fn complete(self, c: CqeResult) -> Self::Output {
        let (result, _) = c.into_parts();
        let fd = result?;
        // SAFETY: kernel returns a valid file descriptor on success
        let owned = unsafe { OwnedFd::from_raw_fd(fd as RawFd) };
        Ok(SharedFd::from(owned))
    }

    fn error(self, e: io::Error) -> Self::Output {
        Err(e)
    }
}

impl Op<Socket> {
    pub fn socket(domain: i32, socket_type: i32, protocol: i32) -> Self {
        Op::submit(Socket {
            domain,
            socket_type,
            protocol,
        })
    }
}
