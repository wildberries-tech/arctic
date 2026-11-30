use std::io;

use io_uring::squeue::Entry as Sqe;

use crate::op::{CqeResult, Op, Operation};

pub struct RemoveBuffers {
    nbufs: u16,
    bgid: u16,
}

impl Operation for RemoveBuffers {
    type Output = io::Result<()>;

    fn sqe(&mut self) -> Sqe {
        io_uring::opcode::RemoveBuffers::new(self.nbufs, self.bgid).build()
    }

    fn complete(self, c: CqeResult) -> Self::Output {
        let (result, _) = c.into_parts();
        result?;
        Ok(())
    }

    fn error(self, e: io::Error) -> Self::Output {
        Err(e)
    }
}

impl Op<RemoveBuffers> {
    pub fn remove_buffers(nbufs: u16, bgid: u16) -> Self {
        Op::submit(RemoveBuffers { nbufs, bgid })
    }
}
