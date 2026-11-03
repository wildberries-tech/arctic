use std::os::fd::AsRawFd;

use error_stack::{Report, ResultExt};
use io_uring::squeue::Entry as Sqe;
use io_uring::types::Fd;

use crate::buffer::BufferView;
use crate::io::SharedFd;
use crate::op::{CqeResult, Op, Operation};
use crate::{Error, Result};

pub struct Send<T: BufferView> {
    fd: SharedFd,
    buf: T,
    flags: i32,
}

impl<T: BufferView + Unpin> Operation for Send<T> {
    type Output = (Result<usize>, T);

    fn sqe(&mut self) -> Sqe {
        io_uring::opcode::Send::new(
            Fd(self.fd.as_raw_fd()),
            self.buf.as_ptr(),
            self.buf.init() as u32,
        )
        .flags(self.flags)
        .build()
    }

    fn complete(self, c: CqeResult) -> Self::Output {
        let (r, _) = c.into_parts();
        (r.map_err(Error::from).attach("Send"), self.buf)
    }

    fn error(self, e: Report<Error>) -> Self::Output {
        (Err(e), self.buf)
    }
}

impl<T: BufferView + Unpin> Op<Send<T>> {
    pub fn send(fd: &SharedFd, buf: T, flags: i32) -> Self {
        Op::submit(Send {
            fd: fd.clone(),
            buf,
            flags,
        })
    }
}
