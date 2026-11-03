use std::os::fd::AsRawFd;

use error_stack::{Report, ResultExt};
use io_uring::squeue::Entry as Sqe;
use io_uring::types::Fd;

use crate::buffer::{BufferView, FixedBuffer};
use crate::io::SharedFd;
use crate::op::{CqeResult, Op, Operation};
use crate::{Error, Result};

pub struct WritevFixed<T: BufferView<Buffer = FixedBuffer>> {
    fd: SharedFd,
    bufs: Vec<T>,
    iovecs: Vec<libc::iovec>,
    offset: u64,
}

impl<T: BufferView<Buffer = FixedBuffer>> WritevFixed<T> {
    fn build_iovecs(bufs: &mut [T]) -> Vec<libc::iovec> {
        bufs.iter()
            .map(|b| libc::iovec {
                iov_base: b.as_ptr() as *mut libc::c_void,
                iov_len: b.init(),
            })
            .collect()
    }
}

impl<T: BufferView<Buffer = FixedBuffer> + Unpin> Operation for WritevFixed<T> {
    type Output = (Result<usize>, Vec<T>);

    fn sqe(&mut self) -> Sqe {
        io_uring::opcode::WritevFixed::new(
            Fd(self.fd.as_raw_fd()),
            self.iovecs.as_ptr(),
            self.iovecs.len() as u32,
            self.bufs.first().map(|b| b.buffer().idx()).unwrap_or(0),
        )
        .offset(self.offset)
        .build()
    }

    fn complete(self, c: CqeResult) -> Self::Output {
        let (r, _) = c.into_parts();
        (r.map_err(Error::from).attach("WritevFixed"), self.bufs)
    }

    fn error(self, e: Report<Error>) -> Self::Output {
        (Err(e), self.bufs)
    }
}

impl<T: BufferView<Buffer = FixedBuffer> + Unpin> Op<WritevFixed<T>> {
    pub fn writev_fixed(fd: &SharedFd, mut bufs: Vec<T>, offset: u64) -> Self {
        let iovecs = WritevFixed::<T>::build_iovecs(&mut bufs);
        Op::submit(WritevFixed {
            fd: fd.clone(),
            bufs,
            iovecs,
            offset,
        })
    }
}
