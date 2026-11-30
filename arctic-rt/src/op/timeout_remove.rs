use std::io;

use io_uring::squeue::Entry as Sqe;

use crate::op::{CqeResult, Op, Operation};

pub struct TimeoutRemove {
    user_data: u64,
}

impl Operation for TimeoutRemove {
    type Output = io::Result<()>;
    fn sqe(&mut self) -> Sqe {
        io_uring::opcode::TimeoutRemove::new(self.user_data).build()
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

impl Op<TimeoutRemove> {
    pub fn timeout_remove(user_data: u64) -> Self {
        Op::submit(TimeoutRemove { user_data })
    }
}
