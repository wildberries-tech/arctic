use std::os::fd::AsRawFd;

use error_stack::{Report, ResultExt};
use io_uring::{squeue::Entry as Sqe, types};

use crate::io::SharedFd;
use crate::op::{CqeResult, MultiShot, Op, Operation, StreamOperation};
use crate::{Error, Result};

#[derive(Debug)]
pub struct PollAdd {
    fd: SharedFd,
    flags: u32,
    multi: bool,
}

impl Operation for PollAdd {
    // Both modes return the readiness-event mask from the CQE result.
    type Output = Result<u32>;

    fn sqe(&mut self) -> Sqe {
        io_uring::opcode::PollAdd::new(types::Fd(self.fd.as_raw_fd()), self.flags)
            .multi(self.multi)
            .build()
    }

    fn complete(self, c: CqeResult) -> Self::Output {
        let (result, _) = c.into_parts();
        result
            .map(|events| events as u32)
            .map_err(Error::from)
            .attach("PollAdd")
    }

    fn error(self, e: Report<Error>) -> Self::Output {
        Err(e)
    }
}

impl StreamOperation for PollAdd {
    fn on_cqe(&mut self, cqe: CqeResult) -> Option<Self::Output> {
        Some(
            cqe.result
                .map(|events| events as u32)
                .map_err(Error::from)
                .attach("Multishot poll failed"),
        )
    }
}

impl Op<PollAdd> {
    pub fn poll_add(fd: &SharedFd, flags: u32) -> Self {
        Op::submit(PollAdd {
            fd: fd.clone(),
            flags,
            multi: false,
        })
    }
}

impl Op<PollAdd, MultiShot> {
    pub fn poll_add_multi(fd: &SharedFd, flags: u32) -> Self {
        Op::submit(PollAdd {
            fd: fd.clone(),
            flags,
            multi: true,
        })
    }
}
