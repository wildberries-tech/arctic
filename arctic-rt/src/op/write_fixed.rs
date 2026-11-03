use std::os::fd::AsRawFd;

use error_stack::{Report, ResultExt};
use io_uring::opcode;
use io_uring::squeue::Entry as Sqe;
use io_uring::types::Fd;

use crate::buffer::{BufferView, FixedBuffer};
use crate::io::SharedFd;
use crate::op::{CqeResult, Op, Operation};
use crate::{Error, Result};

pub struct WriteFixed<T: BufferView<Buffer = FixedBuffer>> {
    fd: SharedFd,
    buf: T,
    offset: u64,
}

impl<T: BufferView<Buffer = FixedBuffer> + Unpin> Operation for WriteFixed<T> {
    type Output = (Result<usize>, T);

    fn sqe(&mut self) -> Sqe {
        // Use the registration index of the fixed buffer's backing chunk.
        opcode::WriteFixed::new(
            Fd(self.fd.as_raw_fd()),
            self.buf.as_ptr(),
            self.buf.init() as u32,
            self.buf.buffer().idx(),
        )
        .offset(self.offset)
        .build()
    }

    fn complete(self, cqe: CqeResult) -> Self::Output {
        let (result, _) = cqe.into_parts();

        (result.map_err(Error::from).attach("WriteFixed"), self.buf)
    }

    fn error(self, err: Report<Error>) -> Self::Output {
        (Err(err), self.buf)
    }
}

impl<T: BufferView<Buffer = FixedBuffer> + Unpin> Op<WriteFixed<T>> {
    pub fn write_fixed(fd: &SharedFd, buf: T, offset: u64) -> Self {
        Op::submit(WriteFixed {
            fd: fd.clone(),
            buf,
            offset,
        })
    }
}
