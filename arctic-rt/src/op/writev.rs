use std::io;
use std::os::fd::AsRawFd;

use io_uring::squeue::Entry as Sqe;
use io_uring::types::Fd;

use crate::buffer::BufferView;
use crate::io::SharedFd;
use crate::io::iovec::IOVecs;
use crate::op::{CqeResult, Op, Operation};

pub struct Writev<T: BufferView> {
    fd: SharedFd,
    iovecs: IOVecs<T>,
    offset: u64,
}

impl<T: BufferView + Unpin> Operation for Writev<T> {
    type Output = (io::Result<usize>, IOVecs<T>);

    fn sqe(&mut self) -> Sqe {
        // The owned iovec allocation and its buffers remain alive until completion.
        io_uring::opcode::Writev::new(
            Fd(self.fd.as_raw_fd()),
            self.iovecs.as_ptr(),
            self.iovecs.len() as u32,
        )
        .offset(self.offset)
        .build()
    }

    fn complete(self, c: CqeResult) -> Self::Output {
        let (result, _) = c.into_parts();

        (result, self.iovecs)
    }

    fn error(self, e: io::Error) -> Self::Output {
        (Err(e), self.iovecs)
    }
}

impl<T: BufferView + Unpin> Op<Writev<T>> {
    pub fn writev(fd: &SharedFd, iovecs: IOVecs<T>, offset: u64) -> Self {
        Op::submit(Writev {
            fd: fd.clone(),
            iovecs,
            offset,
        })
    }
}
