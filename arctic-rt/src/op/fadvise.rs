use std::io;
use std::os::fd::AsRawFd;

use io_uring::squeue::Entry as Sqe;
use io_uring::types::Fd;

use crate::io::SharedFd;
use crate::op::{CqeResult, Op, Operation};

pub struct Fadvise {
    fd: SharedFd,
    len: u64,
    offset: u64,
    advice: i32,
}

impl Operation for Fadvise {
    type Output = io::Result<()>;

    fn sqe(&mut self) -> Sqe {
        io_uring::opcode::Fadvise::new(Fd(self.fd.as_raw_fd()), self.len as i64, self.advice)
            .offset(self.offset)
            .build()
    }

    fn complete(self, c: CqeResult) -> Self::Output {
        let (result, _) = c.into_parts();
        result?;
        Ok(())
    }

    fn error(self, e: io::Error) -> Self::Output {
        Err(e)
    }
}

impl Op<Fadvise> {
    pub fn fadvise(fd: &SharedFd, len: u64, offset: u64, advice: i32) -> Self {
        Op::submit(Fadvise {
            fd: fd.clone(),
            len,
            offset,
            advice,
        })
    }
}
