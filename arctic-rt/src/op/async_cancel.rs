use error_stack::{Report, ResultExt};
use io_uring::squeue::Entry as Sqe;

use crate::op::{CANCELABLE, CqeResult, Op, Operation};
use crate::{Error, Result};

#[derive(Debug)]
pub struct AsyncCancel {
    user_data: u64,
}

impl Operation for AsyncCancel {
    type Output = Result<()>;

    fn sqe(&mut self) -> Sqe {
        io_uring::opcode::AsyncCancel::new(self.user_data).build()
    }

    fn complete(self, c: CqeResult) -> Self::Output {
        let (result, _) = c.into_parts();
        let _ = result.map_err(Error::from).attach("AsyncCancel")?;
        Ok(())
    }

    fn error(self, e: Report<Error>) -> Self::Output {
        Err(e)
    }
}

impl Op<AsyncCancel> {
    pub fn async_cancel(user_data: u64) -> Self {
        Op::submit_and_forget(AsyncCancel { user_data }).add_flag(CANCELABLE)
    }
}
