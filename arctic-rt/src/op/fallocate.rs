use std::io;
use std::os::fd::AsRawFd;

use io_uring::squeue::Entry as Sqe;
use io_uring::types::Fd;

use crate::io::SharedFd;
use crate::op::{CqeResult, Op, Operation};

pub struct Fallocate {
    fd: SharedFd,
    len: u64,
    offset: u64,
    mode: i32,
}

impl Operation for Fallocate {
    type Output = io::Result<()>;

    fn sqe(&mut self) -> Sqe {
        io_uring::opcode::Fallocate::new(Fd(self.fd.as_raw_fd()), self.len)
            .offset(self.offset)
            .mode(self.mode)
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

impl Op<Fallocate> {
    pub fn fallocate(fd: &SharedFd, len: u64, offset: u64, mode: i32) -> Self {
        Op::submit(Fallocate {
            fd: fd.clone(),
            len,
            offset,
            mode,
        })
    }
}
