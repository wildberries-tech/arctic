use std::io;

use io_uring::{squeue::Entry as Sqe, types, types::TimeoutFlags};

use crate::op::{CqeResult, Op, Operation};

pub(crate) struct TimeoutUpdate {
    user_data: u64,
    ts: types::Timespec,
    flags: TimeoutFlags,
}

impl Operation for TimeoutUpdate {
    type Output = io::Result<()>;
    fn sqe(&mut self) -> Sqe {
        // TODO: Keep ts at a stable address across moves of this operation.
        io_uring::opcode::TimeoutUpdate::new(self.user_data, &self.ts as *const _)
            .flags(self.flags)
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

impl Op<TimeoutUpdate> {
    pub(crate) fn timeout_update(user_data: u64, ts: types::Timespec, flags: TimeoutFlags) -> Self {
        Op::submit(TimeoutUpdate {
            user_data,
            ts,
            flags,
        })
    }
}
