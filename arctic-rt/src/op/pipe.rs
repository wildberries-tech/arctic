use std::io;
use std::os::fd::{OwnedFd, RawFd};

use io_uring::squeue::Entry as Sqe;

use crate::io::SharedFd;
use crate::op::{CqeResult, Op, Operation};

const _: () = {
    use std::mem::{align_of, size_of, transmute};
    use std::os::fd::{OwnedFd, RawFd};

    assert!(size_of::<Option<OwnedFd>>() == size_of::<RawFd>());
    assert!(align_of::<Option<OwnedFd>>() == align_of::<RawFd>());

    let none = unsafe { transmute::<Option<OwnedFd>, RawFd>(None) };
    assert!(none == -1);
};

/// Create a pipe (like pipe2) via io_uring (IORING_OP_PIPE).
pub(crate) struct Pipe {
    fds: Vec<Option<OwnedFd>>,
    flags: u32,
}

impl Operation for Pipe {
    type Output = io::Result<(SharedFd, SharedFd)>;

    fn sqe(&mut self) -> Sqe {
        let fds = self.fds.as_mut_ptr() as *mut RawFd as _;
        io_uring::opcode::Pipe::new(fds).flags(self.flags).build()
    }

    fn complete(mut self, cqe: CqeResult) -> Self::Output {
        let _ = cqe.result?;

        let write = self
            .fds
            .pop()
            .flatten()
            .ok_or_else(|| io::Error::other("write: expecting opened fd, got -1"))?;
        let read = self
            .fds
            .pop()
            .flatten()
            .ok_or_else(|| io::Error::other("read: expecting opened fd, got -1"))?;

        Ok((SharedFd::from(read), SharedFd::from(write)))
    }

    fn error(self, e: io::Error) -> Self::Output {
        Err(e)
    }
}

impl Op<Pipe> {
    pub(crate) fn pipe(flags: u32) -> Self {
        Op::submit(Pipe {
            fds: Vec::from([None, None]),
            flags,
        })
    }
}
