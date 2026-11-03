use std::os::fd::AsRawFd;

use error_stack::{Report, ResultExt};
use io_uring::opcode;
use io_uring::squeue::{Entry as Sqe, Flags};
use io_uring::types::Fd;

use crate::buffer::{BufferViewMut, ProvidedBuffer, SharedBufferRing};
use crate::io::SharedFd;
use crate::op::{CqeResult, Op, Operation};
use crate::{Error, Result};

pub struct Recv<T: BufferViewMut> {
    fd: SharedFd,
    buf: T,
    flags: i32,
}

impl<T: BufferViewMut + Unpin> Operation for Recv<T> {
    type Output = (Result<usize>, T);

    fn sqe(&mut self) -> Sqe {
        io_uring::opcode::Recv::new(
            Fd(self.fd.as_raw_fd()),
            self.buf.as_mut_ptr(),
            self.buf.init() as u32,
        )
        .flags(self.flags)
        .build()
    }

    fn complete(self, c: CqeResult) -> Self::Output {
        let (result, _) = c.into_parts();
        (result.map_err(Error::from).attach("Recv"), self.buf)
    }

    fn error(self, e: Report<Error>) -> Self::Output {
        (Err(e), self.buf)
    }
}

impl<T: BufferViewMut + Unpin> Op<Recv<T>> {
    pub fn recv(fd: &SharedFd, buf: T, flags: i32) -> Self {
        Op::submit(Recv {
            fd: fd.clone(),
            buf,
            flags,
        })
    }
}

pub struct RecvProvided {
    fd: SharedFd,
    gid: u16,
}

impl Operation for RecvProvided {
    type Output = Result<(usize, Option<ProvidedBuffer>)>;

    fn sqe(&mut self) -> Sqe {
        opcode::Recv::new(Fd(self.fd.as_raw_fd()), std::ptr::null_mut(), 0)
            .buf_group(self.gid)
            .build()
            .flags(Flags::BUFFER_SELECT)
    }

    fn complete(self, mut cqe: CqeResult) -> Self::Output {
        let buffer = cqe.take_buffer();
        let (result, _) = cqe.into_parts();
        match result {
            // A zero-byte completion may have no selected buffer.
            Ok(recv) => Ok((recv, buffer)),
            Err(err) => Err(Error::from(err)).attach("Recv provided"),
        }
    }

    fn error(self, err: Report<Error>) -> Self::Output {
        Err(err)
    }
}

impl Op<RecvProvided> {
    pub fn recv_provided(fd: &SharedFd, ring: SharedBufferRing) -> Self {
        Op::submit_with_provided(
            RecvProvided {
                fd: fd.clone(),
                gid: ring.id(), // Select the group retained by submit_with_provided below.
            },
            ring,
        )
    }
}
