use std::io;
use std::os::fd::AsRawFd;

use io_uring::{squeue, types};

use crate::buffer::{ProvidedBuffer, SharedBufferRing};
use crate::io::SharedFd;
use crate::op::{CqeResult, MultiShot, Op, Operation, StreamOperation};

#[derive(Debug)]
pub struct RecvMulti {
    fd: SharedFd,
    gid: u16,
    flags: i32,
}

impl Operation for RecvMulti {
    type Output = io::Result<ProvidedBuffer>;

    fn sqe(&mut self) -> squeue::Entry {
        io_uring::opcode::RecvMulti::new(types::Fd(self.fd.as_raw_fd()), self.gid)
            .flags(self.flags)
            .build()
    }

    fn complete(self, mut c: CqeResult) -> Self::Output {
        let buffer = c.take_buffer();
        let (result, _) = c.into_parts();
        result?;
        buffer.ok_or_else(|| io::Error::other("No provided buffer"))
    }

    fn error(self, e: io::Error) -> Self::Output {
        Err(e)
    }
}

impl StreamOperation for RecvMulti {
    fn on_cqe(&mut self, mut cqe: CqeResult) -> Option<Self::Output> {
        let buffer = cqe.take_buffer();
        match cqe.result {
            Err(error) => Some(Err(error)),
            // The runtime already set the view to this CQE's byte range.
            Ok(_) => buffer.map(Ok),
        }
    }
}

impl Op<RecvMulti, MultiShot> {
    pub fn recv_multi(fd: &SharedFd, ring: SharedBufferRing, flags: i32) -> io::Result<Self> {
        Ok(Op::submit_with_provided(
            RecvMulti {
                fd: fd.clone(),
                gid: ring.id(),
                flags,
            },
            ring,
        ))
    }
}
