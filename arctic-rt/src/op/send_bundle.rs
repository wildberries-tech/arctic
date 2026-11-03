use std::os::fd::AsRawFd;

use error_stack::{Report, ResultExt};
use io_uring::{squeue::Entry as Sqe, types};

use crate::io::SharedFd;
use crate::op::{CqeResult, Op, Operation};
use crate::{Error, Result};

pub(crate) struct SendBundle {
    fd: SharedFd,
    buf_group: u16,
    len: u32,
    flags: i32,
}

impl Operation for SendBundle {
    type Output = Result<usize>;

    fn sqe(&mut self) -> Sqe {
        io_uring::opcode::SendBundle::new(types::Fd(self.fd.as_raw_fd()), self.buf_group)
            .len(self.len)
            .flags(self.flags)
            .build()
    }

    fn complete(self, c: CqeResult) -> Self::Output {
        let (result, _) = c.into_parts();
        result.map_err(Error::from).attach("SendBundle")
    }
    fn error(self, e: Report<Error>) -> Self::Output {
        Err(e)
    }
}

impl Op<SendBundle> {
    pub(crate) fn send_bundle(fd: &SharedFd, buf_group: u16, len: u32, flags: i32) -> Self {
        Op::submit(SendBundle {
            fd: fd.clone(),
            buf_group,
            len,
            flags,
        })
    }
}
