use std::io;
use std::os::fd::AsRawFd;

use io_uring::squeue::Entry as Sqe;
use io_uring::types::Fd;

use crate::buffer::BufferView;
use crate::io::SharedFd;
use crate::op::{CqeResult, Op, Operation};

pub struct Write<T: BufferView> {
    fd: SharedFd,
    buf: T,
    offset: u64,
}

impl<T: BufferView + Unpin> Operation for Write<T> {
    type Output = (io::Result<usize>, T);

    fn sqe(&mut self) -> Sqe {
        io_uring::opcode::Write::new(
            Fd(self.fd.as_raw_fd()),
            self.buf.as_ptr(),
            self.buf.init() as u32,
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

impl<T: BufferView + Unpin> Op<Write<T>> {
    pub fn write(fd: &SharedFd, buf: T, offset: u64) -> Self {
        Op::submit(Write {
            fd: fd.clone(),
            buf,
            offset,
        })
    }
}
