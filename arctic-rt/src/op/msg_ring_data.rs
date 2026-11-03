use std::os::fd::AsRawFd;

use error_stack::{Report, ResultExt};
use io_uring::squeue::Entry as Sqe;
use io_uring::types::Fd;

use crate::io::SharedFd;
use crate::op::{CqeResult, Op, Operation};
use crate::{Error, Result};

pub struct MsgRingData {
    ring_fd: SharedFd,
    result: i32,
    user_data: u64,
    user_flags: Option<u32>,
}

impl Operation for MsgRingData {
    type Output = Result<usize>;

    fn sqe(&mut self) -> Sqe {
        io_uring::opcode::MsgRingData::new(
            Fd(self.ring_fd.as_raw_fd()),
            self.result,
            self.user_data,
            self.user_flags,
        )
        .build()
    }

    fn complete(self, c: CqeResult) -> Self::Output {
        let (result, _) = c.into_parts();
        result.map_err(Error::from).attach("MsgRingData")
    }

    fn error(self, e: Report<Error>) -> Self::Output {
        Err(e)
    }
}

impl Op<MsgRingData> {
    pub fn msg_ring_data(
        ring_fd: &SharedFd,
        result: i32,
        user_data: u64,
        user_flags: Option<u32>,
    ) -> Self {
        Op::submit(MsgRingData {
            ring_fd: ring_fd.clone(),
            result,
            user_data,
            user_flags,
        })
    }
}
