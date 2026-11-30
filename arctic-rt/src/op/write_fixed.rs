use std::io;
use std::os::fd::AsRawFd;

use io_uring::opcode;
use io_uring::squeue::Entry as Sqe;
use io_uring::types::Fd;

use crate::buffer::{BufferView, FixedBuffer};
use crate::io::SharedFd;
use crate::op::{CqeResult, Op, Operation};

pub struct WriteFixed<T: BufferView<Buffer = FixedBuffer>> {
    fd: SharedFd,
    buf: T,
    offset: u64,
}

impl<T: BufferView<Buffer = FixedBuffer> + Unpin> Operation for WriteFixed<T> {
    type Output = (io::Result<usize>, T);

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

        (result, self.buf)
    }

    fn error(self, err: io::Error) -> Self::Output {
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
