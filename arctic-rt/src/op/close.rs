use error_stack::{Report, ResultExt};
use io_uring::opcode;
use io_uring::squeue::Entry as Sqe;
use io_uring::types::Fd;

use crate::op::{CqeResult, Op, Operation};
use crate::{Error, Result};

pub struct Close {
    fd: Fd,
}

impl Close {
    pub fn new(fd: Fd) -> Self {
        Self { fd }
    }
}

impl Operation for Close {
    type Output = Result<()>;

    fn sqe(&mut self) -> Sqe {
        opcode::Close::new(self.fd).build()
    }

    fn complete(self, cqe: CqeResult) -> Self::Output {
        let (result, _) = cqe.into_parts();
        let _ = result.map_err(Error::from).attach("Close")?;
        Ok(())
    }

    fn error(self, err: Report<Error>) -> Self::Output {
        Err(err)
    }
}

impl Op<Close> {
    pub fn close(fd: Fd) -> Self {
        Op::submit(Close::new(fd))
    }
}
