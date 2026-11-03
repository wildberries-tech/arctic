use error_stack::{Report, ResultExt};
use io_uring::squeue::Entry as Sqe;

use crate::op::{CqeResult, Op, Operation};
use crate::{Error, Result};

pub(crate) struct Madvise {
    addr: *const libc::c_void,
    len: libc::off_t,
    advice: i32,
}

unsafe impl Send for Madvise {}
unsafe impl Sync for Madvise {}

impl Operation for Madvise {
    type Output = Result<()>;

    fn sqe(&mut self) -> Sqe {
        io_uring::opcode::Madvise::new(self.addr, self.len, self.advice).build()
    }

    fn complete(self, c: CqeResult) -> Self::Output {
        let (result, _) = c.into_parts();
        result.map_err(Error::from).attach("MAdvise")?;
        Ok(())
    }

    fn error(self, e: Report<Error>) -> Self::Output {
        Err(e)
    }
}

impl Op<Madvise> {
    pub(crate) fn madvise(addr: *const libc::c_void, len: libc::off_t, advice: i32) -> Self {
        Op::submit(Madvise { addr, len, advice })
    }
}
