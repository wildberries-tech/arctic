use error_stack::{Report, ResultExt};
use io_uring::{squeue::Entry as Sqe, types, types::TimeoutFlags};

use crate::op::{CqeResult, Op, Operation};
use crate::{Error, Result};

#[derive(Debug)]
pub struct Timeout {
    ts: Box<types::Timespec>,
    count: u32,
    flags: TimeoutFlags,
}

impl Operation for Timeout {
    // Both ordinary completion and ETIME expiration map to Ok(()).
    type Output = Result<()>;

    fn sqe(&mut self) -> Sqe {
        io_uring::opcode::Timeout::new(self.ts.as_ref() as *const _)
            .count(self.count)
            .flags(self.flags)
            .build()
    }

    fn complete(self, c: CqeResult) -> Self::Output {
        let (result, _) = c.into_parts();
        match result {
            Ok(_) => Ok(()),
            Err(err) if err.raw_os_error() == Some(libc::ETIME) => Ok(()),
            Err(err) => Err(Error::from(err)).attach("Timeout"),
        }
    }

    fn error(self, e: Report<Error>) -> Self::Output {
        Err(e)
    }
}

impl Op<Timeout> {
    pub fn timeout(ts: types::Timespec, count: u32, flags: TimeoutFlags) -> Self {
        Op::submit(Timeout {
            ts: Box::new(ts),
            count,
            flags,
        })
    }
}
