use std::os::fd::AsRawFd;

use error_stack::{Report, ResultExt};
use io_uring::squeue::Flags;
use io_uring::{squeue::Entry as Sqe, types};

use crate::buffer::{BufferViewMut, ProvidedBuffer, SharedBufferRing};
use crate::io::SharedFd;
use crate::io::msg::MsgHdr;
use crate::op::{CqeResult, Op, Operation};
use crate::{Error, Result};

pub struct RecvMsg<T> {
    fd: SharedFd,
    msg: MsgHdr<T>,
    flags: u32,
    ioprio: u16,
}

impl<T: BufferViewMut + Unpin> Operation for RecvMsg<T> {
    type Output = (Result<usize>, MsgHdr<T>);

    fn sqe(&mut self) -> Sqe {
        io_uring::opcode::RecvMsg::new(types::Fd(self.fd.as_raw_fd()), self.msg.as_mut())
            .flags(self.flags)
            .ioprio(self.ioprio)
            .build()
    }

    fn complete(self, c: CqeResult) -> Self::Output {
        let (r, _) = c.into_parts();
        (r.map_err(Error::from).attach("RecvMsg"), self.msg)
    }

    fn error(self, e: Report<Error>) -> Self::Output {
        (Err(e), self.msg)
    }
}

impl<T: BufferViewMut + Unpin> Op<RecvMsg<T>> {
    pub fn recv_msg(fd: &SharedFd, msg: MsgHdr<T>, flags: u32, ioprio: u16) -> Self {
        Op::submit(RecvMsg {
            fd: fd.clone(),
            msg,
            flags,
            ioprio,
        })
    }
}

pub struct RecvMsgProvided {
    fd: SharedFd,
    msg: MsgHdr<ProvidedBuffer>,
    flags: u32,
    ioprio: u16,
    gid: u16,
}

impl Operation for RecvMsgProvided {
    type Output = (Result<usize>, MsgHdr<ProvidedBuffer>);

    fn sqe(&mut self) -> Sqe {
        io_uring::opcode::RecvMsg::new(types::Fd(self.fd.as_raw_fd()), self.msg.as_mut())
            .flags(self.flags)
            .ioprio(self.ioprio)
            .buf_group(self.gid)
            .build()
            .flags(Flags::BUFFER_SELECT)
    }

    fn complete(mut self, mut cqe: CqeResult) -> Self::Output {
        let buffer = cqe.take_buffer();
        let (result, _) = cqe.into_parts();

        if let Some(buffer) = buffer {
            self.msg.add_buffer(buffer);
        }

        match result {
            // A zero-byte completion may have no selected buffer.
            Ok(recv) => (Ok(recv), self.msg),
            Err(err) => (Err(Error::from(err)).attach("Recv provided"), self.msg),
        }
    }

    fn error(self, e: Report<Error>) -> Self::Output {
        (Err(e), self.msg)
    }
}

impl Op<RecvMsgProvided> {
    pub fn recv_msg_provided(
        fd: &SharedFd,
        msg: MsgHdr<ProvidedBuffer>,
        flags: u32,
        ioprio: u16,
        ring: SharedBufferRing,
    ) -> Self {
        Op::submit_with_provided(
            RecvMsgProvided {
                fd: fd.clone(),
                msg,
                flags,
                ioprio,
                gid: ring.id(),
            },
            ring,
        )
    }
}
