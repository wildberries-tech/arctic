use std::io;

use io_uring::opcode;
use io_uring::squeue::Entry as Sqe;
use io_uring::types::Fd;

use crate::op::{CqeResult, Op, Operation};

pub struct Close {
    fd: Fd,
}

impl Close {
    pub fn new(fd: Fd) -> Self {
        Self { fd }
    }
}

impl Operation for Close {
    type Output = io::Result<()>;

    fn sqe(&mut self) -> Sqe {
        opcode::Close::new(self.fd).build()
    }

    fn complete(self, cqe: CqeResult) -> Self::Output {
        let (result, _) = cqe.into_parts();
        result.map(|_| ())
    }

    fn error(self, err: io::Error) -> Self::Output {
        Err(err)
    }
}

impl Op<Close> {
    pub fn close(fd: Fd) -> Self {
        Op::submit(Close::new(fd))
    }
}
