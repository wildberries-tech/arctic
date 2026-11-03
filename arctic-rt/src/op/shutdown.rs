use std::os::fd::AsRawFd;

use error_stack::{Report, ResultExt};
use io_uring::{squeue::Entry as Sqe, types};

use crate::io::SharedFd;
use crate::op::{CqeResult, Op, Operation};
use crate::{Error, Result};

pub struct Shutdown {
    fd: SharedFd,
    how: i32,
}

impl Operation for Shutdown {
    type Output = Result<()>;

    fn sqe(&mut self) -> Sqe {
        io_uring::opcode::Shutdown::new(types::Fd(self.fd.as_raw_fd()), self.how).build()
    }

    fn complete(self, c: CqeResult) -> Self::Output {
        let (result, _) = c.into_parts();
        result.map_err(Error::from).attach("Shutdown")?;
        Ok(())
    }

    fn error(self, e: Report<Error>) -> Self::Output {
        Err(e)
    }
}

impl Op<Shutdown> {
    pub fn shutdown(fd: &SharedFd, how: i32) -> Self {
        Op::submit(Shutdown {
            fd: fd.clone(),
            how,
        })
    }
}
