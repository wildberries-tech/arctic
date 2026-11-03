use std::os::fd::AsRawFd;

use error_stack::{Report, ResultExt};
use io_uring::squeue::Entry as Sqe;
use io_uring::types::{DestinationSlot, Fd, Fixed};

use crate::io::SharedFd;
use crate::op::{CqeResult, Op, Operation};
use crate::{Error, Result};

pub struct MsgRingSendFd {
    ring_fd: SharedFd,
    fixed_slot_src: Fixed,
    dest_slot_index: DestinationSlot,
    user_data: u64,
    opcode_flags: Option<u32>,
}

impl Operation for MsgRingSendFd {
    type Output = Result<usize>;

    fn sqe(&mut self) -> Sqe {
        let builder = io_uring::opcode::MsgRingSendFd::new(
            Fd(self.ring_fd.as_raw_fd()),
            self.fixed_slot_src,
            self.dest_slot_index,
            self.user_data,
        );
        let builder = if let Some(flags) = self.opcode_flags {
            builder.opcode_flags(flags)
        } else {
            builder
        };
        builder.build()
    }

    fn complete(self, c: CqeResult) -> Self::Output {
        let (result, _) = c.into_parts();
        result.map_err(Error::from).attach("MsgRingSendFd")
    }

    fn error(self, e: Report<Error>) -> Self::Output {
        Err(e)
    }
}

impl Op<MsgRingSendFd> {
    pub fn msg_ring_send_fd(
        ring_fd: &SharedFd,
        fixed_slot_src: Fixed,
        dest_slot_index: DestinationSlot,
        user_data: u64,
        opcode_flags: Option<u32>,
    ) -> Self {
        Op::submit(MsgRingSendFd {
            ring_fd: ring_fd.clone(),
            fixed_slot_src,
            dest_slot_index,
            user_data,
            opcode_flags,
        })
    }
}
