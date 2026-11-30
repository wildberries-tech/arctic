use std::io;
use std::os::fd::{FromRawFd, OwnedFd, RawFd};

use io_uring::squeue::Entry as Sqe;

use crate::io::SharedFd;
use crate::op::{CqeResult, Op, Operation};

/// Create a pipe (like pipe2) via io_uring (IORING_OP_PIPE).
pub(crate) struct Pipe {
    fds: [RawFd; 2],
    flags: u32,
}

impl Operation for Pipe {
    type Output = io::Result<(SharedFd, SharedFd)>;

    fn sqe(&mut self) -> Sqe {
        // The kernel writes two descriptors through this pointer.
        // TODO: Keep the output array at a stable address when Self moves into Op.
        io_uring::opcode::Pipe::new(self.fds.as_mut_ptr())
            .flags(self.flags)
            .build()
    }

    fn complete(self, c: CqeResult) -> Self::Output {
        let (res, _) = c.into_parts();
        res?;
        // Convert the stored descriptor numbers after success. This also depends
        // on the kernel having written this array at a stable address.
        let r = unsafe { OwnedFd::from_raw_fd(self.fds[0]) };
        let w = unsafe { OwnedFd::from_raw_fd(self.fds[1]) };
        Ok((SharedFd::from(r), SharedFd::from(w)))
    }

    fn error(self, e: io::Error) -> Self::Output {
        Err(e)
    }
}

impl Op<Pipe> {
    pub(crate) fn pipe(flags: u32) -> Self {
        Op::submit(Pipe {
            fds: [-1, -1],
            flags,
        })
    }
}
