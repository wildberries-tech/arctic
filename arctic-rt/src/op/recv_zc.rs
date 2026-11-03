use std::os::fd::AsRawFd;

use error_stack::{Report, ResultExt};
use io_uring::{squeue::Entry as Sqe, types};

use crate::io::SharedFd;
use crate::op::{CqeResult, Op, Operation};
use crate::{Error, Result};

pub(crate) struct RecvZc {
    fd: SharedFd,
    len: u32,
    ifq: u32,
    ioprio: u16,
}

impl Operation for RecvZc {
    type Output = Result<(usize, u32)>; // bytes, CQE flags

    fn sqe(&mut self) -> Sqe {
        io_uring::opcode::RecvZc::new(types::Fd(self.fd.as_raw_fd()), self.len)
            .ifq(self.ifq)
            .ioprio(self.ioprio)
            .build()
    }

    fn complete(self, c: CqeResult) -> Self::Output {
        let (result, flags) = c.into_parts();
        let len = result.map_err(Error::from).attach("RecvZc")?;
        Ok((len, flags))
    }

    fn error(self, e: Report<Error>) -> Self::Output {
        Err(e)
    }
}

impl Op<RecvZc> {
    pub(crate) fn recv_zc(fd: &SharedFd, len: u32, ifq: u32, ioprio: u16) -> Self {
        Op::submit(RecvZc {
            fd: fd.clone(),
            len,
            ifq,
            ioprio,
        })
    }
}
