use std::io;

use io_uring::squeue::Entry as Sqe;

use crate::io::SharedFd;
use crate::op::{CqeResult, Op, Operation, Submission};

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

    fn submission(&mut self) -> Submission {
        // SAFETY: a successful non-direct socket request transfers a new descriptor.
        unsafe { Submission::fd(self.sqe()) }
    }

    fn complete(self, cqe: CqeResult) -> Self::Output {
        cqe.try_into_fd().map(SharedFd::from)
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
