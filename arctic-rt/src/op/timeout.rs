use std::io;

use io_uring::{squeue::Entry as Sqe, types, types::TimeoutFlags};

use crate::op::{CqeResult, Op, Operation};

#[derive(Debug)]
pub struct Timeout {
    ts: Box<types::Timespec>,
    count: u32,
    flags: TimeoutFlags,
}

impl Operation for Timeout {
    type Output = io::Result<()>;

    fn sqe(&mut self) -> Sqe {
        io_uring::opcode::Timeout::new(self.ts.as_ref() as *const _)
            .count(self.count)
            .flags(self.flags)
            .build()
    }

    fn complete(self, c: CqeResult) -> Self::Output {
        let (result, _) = c.into_parts();
        match result {
            Err(error) if error.raw_os_error() == Some(libc::ETIME) => Ok(()),
            result => result.map(|_| ()),
        }
    }

    fn error(self, e: io::Error) -> Self::Output {
        Err(e)
    }
}

impl Op<Timeout> {
    /// Submit a timeout that completes successfully when it expires.
    pub fn timeout(ts: types::Timespec, count: u32, flags: TimeoutFlags) -> Self {
        Op::submit(Timeout {
            ts: Box::new(ts),
            count,
            flags,
        })
    }
}
