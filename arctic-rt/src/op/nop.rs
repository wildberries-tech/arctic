//! The io_uring NOP operation.

use std::io;

use io_uring::squeue::Entry as Sqe;

use crate::op::{CqeResult, Op, Operation};

pub struct Nop;

impl Operation for Nop {
    type Output = io::Result<usize>;

    fn sqe(&mut self) -> Sqe {
        io_uring::opcode::Nop::new().build()
    }

    fn complete(self, cqe: CqeResult) -> Self::Output {
        let (result, _) = cqe.into_parts();
        result
    }

    fn error(self, err: io::Error) -> Self::Output {
        Err(err)
    }
}

impl Op<Nop> {
    pub fn nop() -> Self {
        Op::submit(Nop)
    }
}
