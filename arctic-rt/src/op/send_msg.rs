use std::os::fd::AsRawFd;

use error_stack::{Report, ResultExt};
use io_uring::{squeue::Entry as Sqe, types};

use crate::buffer::BufferView;
use crate::io::SharedFd;
use crate::io::msg::MsgHdr;
use crate::op::{CqeResult, Op, Operation};
use crate::{Error, Result};

pub struct SendMsg<T> {
    fd: SharedFd,
    msg: MsgHdr<T>,
    flags: u32,
    ioprio: u16,
}

impl<T: BufferView + Unpin> Operation for SendMsg<T> {
    type Output = (Result<usize>, MsgHdr<T>);

    fn sqe(&mut self) -> Sqe {
        io_uring::opcode::SendMsg::new(types::Fd(self.fd.as_raw_fd()), self.msg.as_ref())
            .flags(self.flags)
            .ioprio(self.ioprio)
            .build()
    }

    fn complete(self, c: CqeResult) -> Self::Output {
        let (result, _) = c.into_parts();
        (result.map_err(Error::from).attach("SendMsg"), self.msg)
    }

    fn error(self, e: Report<Error>) -> Self::Output {
        (Err(e), self.msg)
    }
}

impl<T: BufferView + Unpin> Op<SendMsg<T>> {
    pub fn send_msg(fd: &SharedFd, msg: MsgHdr<T>, flags: u32, ioprio: u16) -> Self {
        Op::submit(SendMsg {
            fd: fd.clone(),
            msg,
            flags,
            ioprio,
        })
    }
}
