use std::os::fd::AsRawFd;

use error_stack::{Report, ResultExt};
use io_uring::squeue::Entry as Sqe;
use io_uring::types::Fd;

use crate::buffer::{BufferViewMut, FixedBuffer};
use crate::io::SharedFd;
use crate::op::{CqeResult, Op, Operation};
use crate::{Error, Result};

pub struct ReadvFixed<T: BufferViewMut<BufferMut = FixedBuffer>> {
    fd: SharedFd,
    bufs: Vec<T>,
    iovecs: Vec<libc::iovec>,
    offset: u64,
}

impl<T: BufferViewMut<BufferMut = FixedBuffer>> ReadvFixed<T> {
    fn build_iovecs(bufs: &mut [T]) -> Vec<libc::iovec> {
        bufs.iter_mut()
            .map(|b| libc::iovec {
                iov_base: b.as_mut_ptr() as *mut libc::c_void,
                iov_len: b.init(),
            })
            .collect()
    }
}

impl<T: BufferViewMut<BufferMut = FixedBuffer>> Operation for ReadvFixed<T> {
    type Output = (Result<usize>, Vec<T>);

    fn sqe(&mut self) -> Sqe {
        io_uring::opcode::ReadvFixed::new(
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
        (r.map_err(Error::from).attach("ReadvFixed"), self.bufs)
    }

    fn error(self, e: Report<Error>) -> Self::Output {
        (Err(e), self.bufs)
    }
}

impl<T: BufferViewMut<BufferMut = FixedBuffer>> Op<ReadvFixed<T>> {
    pub fn readv_fixed(fd: &SharedFd, mut bufs: Vec<T>, offset: u64) -> Self {
        let iovecs = ReadvFixed::<T>::build_iovecs(&mut bufs);

        Op::submit(ReadvFixed {
            fd: fd.clone(),
            bufs,
            iovecs,
            offset,
        })
    }
}
