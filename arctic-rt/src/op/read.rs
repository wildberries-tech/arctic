use std::os::fd::AsRawFd;

use error_stack::{Report, ResultExt};
use io_uring::squeue::Entry as Sqe;
use io_uring::types::Fd;

use crate::buffer::BufferViewMut;
use crate::io::SharedFd;
use crate::op::{CqeResult, Op, Operation};
use crate::{Error, Result};

pub struct Read<T: BufferViewMut> {
    fd: SharedFd,
    buf: T,
    offset: u64,
}

impl<T: BufferViewMut + Unpin> Operation for Read<T> {
    type Output = (Result<usize>, T);

    fn sqe(&mut self) -> Sqe {
        io_uring::opcode::Read::new(
            Fd(self.fd.as_raw_fd()),
            self.buf.as_mut_ptr(),
            self.buf.init() as u32,
        )
        .offset(self.offset)
        .build()
    }

    fn complete(self, cqe: CqeResult) -> Self::Output {
        let (result, _) = cqe.into_parts();
        (result.map_err(Error::from).attach("Read"), self.buf)
    }

    fn error(self, err: Report<Error>) -> Self::Output {
        (Err(err), self.buf)
    }
}

impl<T: BufferViewMut> Op<Read<T>> {
    pub fn read(fd: &SharedFd, buf: T, offset: u64) -> Self {
        Op::submit(Read {
            fd: fd.clone(),
            buf,
            offset,
        })
    }
}
