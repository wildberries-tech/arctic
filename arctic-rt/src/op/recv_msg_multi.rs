use std::os::fd::AsRawFd;

use error_stack::{Report, ResultExt};
use io_uring::{squeue::Entry as Sqe, types};

use crate::io::SharedFd;
use crate::op::{CqeResult, Op, Operation};
use crate::{Error, Result};

pub(crate) struct RecvMsgMulti {
    fd: SharedFd,
    msg: *const libc::msghdr,
    buf_group: u16,
    flags: u32,
    ioprio: u16,
}

unsafe impl Send for RecvMsgMulti {}
unsafe impl Sync for RecvMsgMulti {}

impl Operation for RecvMsgMulti {
    type Output = Result<u32>; // return CQE flags

    fn sqe(&mut self) -> Sqe {
        io_uring::opcode::RecvMsgMulti::new(
            types::Fd(self.fd.as_raw_fd()),
            self.msg,
            self.buf_group,
        )
        .flags(self.flags)
        .ioprio(self.ioprio)
        .build()
    }

    fn complete(self, c: CqeResult) -> Self::Output {
        let (result, flags) = c.into_parts();
        result.map_err(Error::from).attach("RecvMsgMulti")?;
        Ok(flags)
    }
    fn error(self, e: Report<Error>) -> Self::Output {
        Err(e)
    }
}

impl Op<RecvMsgMulti> {
    pub(crate) fn recv_msg_multi(
        fd: &SharedFd,
        msg: *const libc::msghdr,
        buf_group: u16,
        flags: u32,
        ioprio: u16,
    ) -> Self {
        Op::submit(RecvMsgMulti {
            fd: fd.clone(),
            msg,
            buf_group,
            flags,
            ioprio,
        })
    }
}
