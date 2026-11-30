use std::io;
use std::os::fd::AsRawFd;

use io_uring::{squeue::Entry as Sqe, types};

use crate::io::SharedFd;
use crate::op::{CqeResult, Op, Operation};

pub(crate) struct ReadMulti {
    fd: SharedFd,
    len: u32,
    buf_group: u16,
    offset: u64,
}

impl Operation for ReadMulti {
    // This single-result wrapper returns flags from the final CQE, discarding its byte count.
    type Output = io::Result<u32>;

    fn sqe(&mut self) -> Sqe {
        io_uring::opcode::ReadMulti::new(types::Fd(self.fd.as_raw_fd()), self.len, self.buf_group)
            .offset(self.offset)
            .build()
    }

    fn complete(self, c: CqeResult) -> Self::Output {
        let (result, flags) = c.into_parts();
        result?;
        Ok(flags)
    }

    fn error(self, e: io::Error) -> Self::Output {
        Err(e)
    }
}

impl Op<ReadMulti> {
    pub(crate) fn read_multi(fd: &SharedFd, len: u32, buf_group: u16, offset: u64) -> Self {
        Op::submit(ReadMulti {
            fd: fd.clone(),
            len,
            buf_group,
            offset,
        })
    }
}
