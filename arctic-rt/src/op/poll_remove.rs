use error_stack::{Report, ResultExt};
use io_uring::squeue::Entry as Sqe;

use crate::op::{CqeResult, Op, Operation};
use crate::{Error, Result};

pub struct PollRemove {
    user_data: u64,
}

impl Operation for PollRemove {
    type Output = Result<()>; // Ok if removed, ENOENT if not found

    fn sqe(&mut self) -> Sqe {
        io_uring::opcode::PollRemove::new(self.user_data).build()
    }

    fn complete(self, c: CqeResult) -> Self::Output {
        let (result, _) = c.into_parts();
        result.map_err(Error::from).attach("PollRemove")?;
        Ok(())
    }

    fn error(self, e: Report<Error>) -> Self::Output {
        Err(e)
    }
}

impl Op<PollRemove> {
    pub fn poll_remove(user_data: u64) -> Self {
        Op::submit(PollRemove { user_data })
    }
}
