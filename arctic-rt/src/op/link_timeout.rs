use std::io;

use io_uring::{squeue::Entry as Sqe, types, types::TimeoutFlags};

use crate::op::{CqeResult, Op, Operation};

pub(crate) struct LinkTimeout {
    ts: types::Timespec,
    flags: TimeoutFlags,
}

impl Operation for LinkTimeout {
    type Output = io::Result<()>;

    fn sqe(&mut self) -> Sqe {
        // TODO: Keep ts at a stable address across moves of this operation.
        io_uring::opcode::LinkTimeout::new(&self.ts as *const _)
            .flags(self.flags)
            .build()
    }

    fn complete(self, c: CqeResult) -> Self::Output {
        let (result, _) = c.into_parts();
        result.map(|_| ())
    }

    fn error(self, e: io::Error) -> Self::Output {
        Err(e)
    }
}

impl Op<LinkTimeout> {
    pub(crate) fn link_timeout(ts: types::Timespec, flags: TimeoutFlags) -> Self {
        Op::submit(LinkTimeout { ts, flags })
    }
}
