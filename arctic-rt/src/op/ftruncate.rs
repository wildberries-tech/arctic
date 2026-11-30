use std::io;
use std::os::fd::AsRawFd;

use io_uring::squeue::Entry as Sqe;
use io_uring::types::Fd;

use crate::io::SharedFd;
use crate::op::{CqeResult, Op, Operation};

pub struct Ftruncate {
    fd: SharedFd,
    len: u64,
}

impl Operation for Ftruncate {
    type Output = io::Result<()>;

    fn sqe(&mut self) -> Sqe {
        io_uring::opcode::Ftruncate::new(Fd(self.fd.as_raw_fd()), self.len).build()
    }

    fn complete(self, c: CqeResult) -> Self::Output {
        let (result, _) = c.into_parts();
        result.map(|_| ())
    }

    fn error(self, e: io::Error) -> Self::Output {
        Err(e)
    }
}

impl Op<Ftruncate> {
    pub fn ftruncate(fd: &SharedFd, len: u64) -> Self {
        Op::submit(Ftruncate {
            fd: fd.clone(),
            len,
        })
    }
}
