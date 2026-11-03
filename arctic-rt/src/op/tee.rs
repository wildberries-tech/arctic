use std::os::fd::AsRawFd;

use error_stack::{Report, ResultExt};
use io_uring::{squeue::Entry as Sqe, types};

use crate::io::SharedFd;
use crate::op::{CqeResult, Op, Operation};
use crate::{Error, Result};

pub struct Tee {
    fd_in: SharedFd,
    fd_out: SharedFd,
    len: u32,
    flags: u32,
}

impl Operation for Tee {
    type Output = Result<usize>;

    fn sqe(&mut self) -> Sqe {
        io_uring::opcode::Tee::new(
            types::Fd(self.fd_in.as_raw_fd()),
            types::Fd(self.fd_out.as_raw_fd()),
            self.len,
        )
        .flags(self.flags)
        .build()
    }

    fn complete(self, c: CqeResult) -> Self::Output {
        let (result, _) = c.into_parts();
        result.map_err(Error::from).attach("Tee")
    }

    fn error(self, e: Report<Error>) -> Self::Output {
        Err(e)
    }
}

impl Op<Tee> {
    pub fn tee(fd_in: &SharedFd, fd_out: &SharedFd, len: u32, flags: u32) -> Self {
        Op::submit(Tee {
            fd_in: fd_in.clone(),
            fd_out: fd_out.clone(),
            len,
            flags,
        })
    }
}
