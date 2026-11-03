use std::os::fd::AsRawFd;

use error_stack::{Report, ResultExt};
use io_uring::squeue::Entry as Sqe;
use io_uring::types::Fd;

use crate::buffer::{BufferViewMut, FixedBuffer};
use crate::io::SharedFd;
use crate::op::{CqeResult, Op, Operation};
use crate::{Error, Result};

pub struct ReadFixed<T: BufferViewMut<BufferMut = FixedBuffer>> {
    fd: SharedFd,
    buf: T,
    offset: u64,
}

impl<T: BufferViewMut<BufferMut = FixedBuffer> + Unpin> Op<ReadFixed<T>> {
    pub fn read_fixed(fd: &SharedFd, buf: T, offset: u64) -> Self {
        Op::submit(ReadFixed {
            fd: fd.clone(),
            buf,
            offset,
        })
    }
}

impl<T: BufferViewMut<BufferMut = FixedBuffer>> Operation for ReadFixed<T> {
    type Output = (Result<usize>, T);

    fn sqe(&mut self) -> Sqe {
        io_uring::opcode::ReadFixed::new(
            Fd(self.fd.as_raw_fd()),
            self.buf.as_mut_ptr(),
            self.buf.init() as u32,
            self.buf.buffer().idx(),
        )
        .offset(self.offset)
        .build()
    }

    fn complete(self, cqe: CqeResult) -> Self::Output {
        let (result, _) = cqe.into_parts();
        (result.map_err(Error::from).attach("ReadFixed"), self.buf)
    }

    fn error(self, err: Report<Error>) -> Self::Output {
        (Err(err), self.buf)
    }
}
