//! The io_uring NOP operation.

use error_stack::{Report, ResultExt};
use io_uring::squeue::Entry as Sqe;

use crate::op::{CqeResult, Op, Operation};
use crate::{Error, Result};

pub struct Nop;

impl Operation for Nop {
    type Output = Result<usize>;

    fn sqe(&mut self) -> Sqe {
        io_uring::opcode::Nop::new().build()
    }

    fn complete(self, cqe: CqeResult) -> Self::Output {
        let (result, _) = cqe.into_parts();
        result.map_err(Error::from).attach("Nop")
    }

    fn error(self, err: Report<Error>) -> Self::Output {
        Err(err)
    }
}

impl Op<Nop> {
    pub fn nop() -> Self {
        Op::submit(Nop)
    }
}
