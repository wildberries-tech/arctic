use std::os::fd::AsRawFd;

use error_stack::{Report, ResultExt};
use io_uring::{squeue::Entry as Sqe, types};

use crate::io::SharedFd;
use crate::op::{CqeResult, Op, Operation};
use crate::{Error, Result};

pub(crate) struct RecvMultiBundle {
    fd: SharedFd,
    buf_group: u16,
    flags: i32,
}

impl Operation for RecvMultiBundle {
    type Output = Result<u32>; // CQE flags

    fn sqe(&mut self) -> Sqe {
        io_uring::opcode::RecvMultiBundle::new(types::Fd(self.fd.as_raw_fd()), self.buf_group)
            .flags(self.flags)
            .build()
    }

    fn complete(self, c: CqeResult) -> Self::Output {
        let (result, flags) = c.into_parts();
        result.map_err(Error::from).attach("RecvMultiBundle")?;
        Ok(flags)
    }
    fn error(self, e: Report<Error>) -> Self::Output {
        Err(e)
    }
}

impl Op<RecvMultiBundle> {
    pub(crate) fn recv_multi_bundle(fd: &SharedFd, buf_group: u16, flags: i32) -> Self {
        Op::submit(RecvMultiBundle {
            fd: fd.clone(),
            buf_group,
            flags,
        })
    }
}
