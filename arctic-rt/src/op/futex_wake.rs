use std::io;

use io_uring::squeue::Entry as Sqe;

use crate::op::{CqeResult, Op, Operation};

pub(crate) struct FutexWake {
    futex: *const u32,
    val: u64,
    mask: u64,
    futex_flags: u32,
}

unsafe impl Send for FutexWake {}
unsafe impl Sync for FutexWake {}

impl Operation for FutexWake {
    type Output = io::Result<usize>;

    fn sqe(&mut self) -> Sqe {
        io_uring::opcode::FutexWake::new(self.futex, self.val, self.mask, self.futex_flags).build()
    }

    fn complete(self, c: CqeResult) -> Self::Output {
        let (result, _) = c.into_parts();
        result
    }

    fn error(self, e: io::Error) -> Self::Output {
        Err(e)
    }
}

impl Op<FutexWake> {
    pub(crate) fn futex_wake(futex: *const u32, val: u64, mask: u64, futex_flags: u32) -> Self {
        Op::submit(FutexWake {
            futex,
            val,
            mask,
            futex_flags,
        })
    }
}
