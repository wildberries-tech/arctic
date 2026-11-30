use std::io;
use std::os::fd::AsRawFd;

use io_uring::{squeue::Entry as Sqe, types};

use crate::io::SharedFd;
use crate::op::{CqeResult, Op, Operation};

#[derive(Debug)]
pub struct Listen {
    fd: SharedFd,
    backlog: i32,
}

impl Operation for Listen {
    type Output = io::Result<()>;

    fn sqe(&mut self) -> Sqe {
        io_uring::opcode::Listen::new(types::Fd(self.fd.as_raw_fd()), self.backlog).build()
    }

    fn complete(self, c: CqeResult) -> Self::Output {
        let (result, _) = c.into_parts();
        result.map(|_| ())
    }

    fn error(self, e: io::Error) -> Self::Output {
        Err(e)
    }
}

impl Op<Listen> {
    pub fn listen(fd: &SharedFd, backlog: i32) -> Self {
        Op::submit(Listen {
            fd: fd.clone(),
            backlog,
        })
    }
}
