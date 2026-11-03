use std::os::fd::AsRawFd;

use error_stack::{Report, ResultExt};
use io_uring::squeue::Entry as Sqe;
use io_uring::types::{Fd, FsyncFlags};

use crate::io::SharedFd;
use crate::op::{CqeResult, Op, Operation};
use crate::{Error, Result};

pub struct Fsync {
    fd: SharedFd,
    flags: FsyncFlags,
}

impl Operation for Fsync {
    type Output = Result<()>;

    fn sqe(&mut self) -> Sqe {
        io_uring::opcode::Fsync::new(Fd(self.fd.as_raw_fd()))
            .flags(self.flags)
            .build()
    }

    fn complete(self, c: CqeResult) -> Self::Output {
        let (result, _) = c.into_parts();
        let _ = result.map_err(Error::from).attach("FSync")?;
        Ok(())
    }

    fn error(self, e: Report<Error>) -> Self::Output {
        Err(e)
    }
}

impl Op<Fsync> {
    pub fn fsync(fd: &SharedFd, flags: FsyncFlags) -> Self {
        Op::submit(Fsync {
            fd: fd.clone(),
            flags,
        })
    }
}
