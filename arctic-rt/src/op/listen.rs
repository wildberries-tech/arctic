use std::os::fd::AsRawFd;

use error_stack::{Report, ResultExt};
use io_uring::{squeue::Entry as Sqe, types};

use crate::io::SharedFd;
use crate::op::{CqeResult, Op, Operation};
use crate::{Error, Result};

#[derive(Debug)]
pub struct Listen {
    fd: SharedFd,
    backlog: i32,
}

impl Operation for Listen {
    type Output = Result<()>;

    fn sqe(&mut self) -> Sqe {
        io_uring::opcode::Listen::new(types::Fd(self.fd.as_raw_fd()), self.backlog).build()
    }

    fn complete(self, c: CqeResult) -> Self::Output {
        let (result, _) = c.into_parts();
        let _ = result.map_err(Error::from).attach("Listen")?;
        Ok(())
    }

    fn error(self, e: Report<Error>) -> Self::Output {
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
