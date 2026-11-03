use error_stack::{Report, ResultExt};
use io_uring::squeue::Entry as Sqe;

use crate::op::{CANCELABLE, CqeResult, Op, Operation};
use crate::{Error, Result};

// TODO: Replace the current AsyncCancel SQE with the AsyncCancel2 builder.
pub(crate) struct AsyncCancel2 {
    user_data: u64,
}

impl Operation for AsyncCancel2 {
    type Output = Result<()>;

    fn sqe(&mut self) -> Sqe {
        io_uring::opcode::AsyncCancel::new(self.user_data).build()
    }

    fn complete(self, c: CqeResult) -> Self::Output {
        let (result, _) = c.into_parts();
        let _ = result.map_err(Error::from).attach("AsyncCancel2")?;
        Ok(())
    }

    fn error(self, e: Report<Error>) -> Self::Output {
        Err(e)
    }
}

impl Op<AsyncCancel2> {
    pub(crate) fn async_cancel2(user_data: u64) -> Self {
        Op::submit_and_forget(AsyncCancel2 { user_data }).add_flag(CANCELABLE)
    }
}
