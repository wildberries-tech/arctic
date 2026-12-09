use std::io;
use std::os::fd::OwnedFd;

use io_uring::squeue::Entry as Sqe;
use io_uring::types::Fixed;

use crate::op::{CqeResult, Op, Operation, Submission};

pub struct FixedFdInstall {
    fd: Fixed,
    file_flags: u32,
}

impl Operation for FixedFdInstall {
    type Output = io::Result<OwnedFd>;

    fn sqe(&mut self) -> Sqe {
        io_uring::opcode::FixedFdInstall::new(self.fd, self.file_flags).build()
    }

    fn submission(&mut self) -> Submission {
        // SAFETY: a successful install transfers a new process file descriptor.
        unsafe { Submission::fd(self.sqe()) }
    }

    fn complete(self, cqe: CqeResult) -> Self::Output {
        cqe.try_into_fd()
    }

    fn error(self, e: io::Error) -> Self::Output {
        Err(e)
    }
}

impl Op<FixedFdInstall> {
    pub fn fixed_fd_install(fd: Fixed, file_flags: u32) -> Self {
        Op::submit(FixedFdInstall { fd, file_flags })
    }
}
