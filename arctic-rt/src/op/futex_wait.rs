use error_stack::{Report, ResultExt};
use io_uring::squeue::Entry as Sqe;

use crate::op::{CqeResult, Op, Operation};
use crate::{Error, Result};

pub(crate) struct FutexWait {
    futex: *const u32,
    val: u64,
    mask: u64,
    futex_flags: u32,
}

unsafe impl Send for FutexWait {}
unsafe impl Sync for FutexWait {}

impl Operation for FutexWait {
    type Output = Result<usize>;

    fn sqe(&mut self) -> Sqe {
        io_uring::opcode::FutexWait::new(self.futex, self.val, self.mask, self.futex_flags).build()
    }

    fn complete(self, c: CqeResult) -> Self::Output {
        let (result, _) = c.into_parts();
        result.map_err(Error::from).attach("FutexWait")
    }

    fn error(self, e: Report<Error>) -> Self::Output {
        Err(e)
    }
}

impl Op<FutexWait> {
    pub(crate) fn futex_wait(futex: *const u32, val: u64, mask: u64, futex_flags: u32) -> Self {
        Op::submit(FutexWait {
            futex,
            val,
            mask,
            futex_flags,
        })
    }
}
