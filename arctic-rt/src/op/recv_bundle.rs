use std::io;
use std::os::fd::AsRawFd;

use io_uring::{squeue::Entry as Sqe, types};

use crate::io::SharedFd;
use crate::op::{CqeResult, Op, Operation};

pub(crate) struct RecvBundle {
    fd: SharedFd,
    buf_group: u16,
    flags: i32,
}

impl Operation for RecvBundle {
    type Output = io::Result<usize>;

    fn sqe(&mut self) -> Sqe {
        io_uring::opcode::RecvBundle::new(types::Fd(self.fd.as_raw_fd()), self.buf_group)
            .flags(self.flags)
            .build()
    }

    fn complete(self, c: CqeResult) -> Self::Output {
        let (result, _) = c.into_parts();
        result
    }
    fn error(self, e: io::Error) -> Self::Output {
        Err(e)
    }
}

impl Op<RecvBundle> {
    pub(crate) fn recv_bundle(fd: &SharedFd, buf_group: u16, flags: i32) -> Self {
        Op::submit(RecvBundle {
            fd: fd.clone(),
            buf_group,
            flags,
        })
    }
}
