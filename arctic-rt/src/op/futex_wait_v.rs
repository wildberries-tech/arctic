use std::io;

use io_uring::{squeue::Entry as Sqe, types::FutexWaitV as FutexWaitVItem};

use crate::op::{CqeResult, Op, Operation};

pub(crate) struct FutexWaitV {
    futexv: *const FutexWaitVItem,
    nr_futex: u32,
    flags: u32,
}

unsafe impl Send for FutexWaitV {}
unsafe impl Sync for FutexWaitV {}

impl Operation for FutexWaitV {
    type Output = io::Result<usize>;

    fn sqe(&mut self) -> Sqe {
        io_uring::opcode::FutexWaitV::new(self.futexv, self.nr_futex)
            .flags(self.flags)
            .build()
    }

    fn complete(self, c: CqeResult) -> Self::Output {
        let (result, _) = c.into_parts();
        result
    }

    fn error(self, e: io::Error) -> Self::Output {
        Err(e)
    }
}

impl Op<FutexWaitV> {
    pub(crate) fn futex_wait_v(futexv: *const FutexWaitVItem, nr_futex: u32, flags: u32) -> Self {
        Op::submit(FutexWaitV {
            futexv,
            nr_futex,
            flags,
        })
    }
}
