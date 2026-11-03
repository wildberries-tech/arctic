use std::os::fd::AsRawFd;

use error_stack::{Report, ResultExt};
use io_uring::squeue::Entry as Sqe;
use io_uring::types::Fd;

use crate::buffer::BufferViewMut;
use crate::io::SharedFd;
use crate::op::{CqeResult, Op, Operation};
use crate::{Error, Result};

pub struct Readv<T: BufferViewMut> {
    fd: SharedFd,
    bufs: Vec<T>,
    iovecs: Vec<libc::iovec>,
    offset: u64,
}

impl<T: BufferViewMut> Readv<T> {
    fn build_iovecs(bufs: &mut [T]) -> Vec<libc::iovec> {
        bufs.iter_mut()
            .map(|b| libc::iovec {
                iov_base: b.as_mut_ptr() as *mut libc::c_void,
                iov_len: b.init(),
            })
            .collect()
    }
}

impl<T: BufferViewMut + Unpin> Operation for Readv<T> {
    type Output = (Result<usize>, Vec<T>);

    fn sqe(&mut self) -> Sqe {
        io_uring::opcode::Readv::new(
            Fd(self.fd.as_raw_fd()),
            self.iovecs.as_ptr(),
            self.iovecs.len() as u32,
        )
        .offset(self.offset)
        .build()
    }

    fn complete(self, c: CqeResult) -> Self::Output {
        let (result, _) = c.into_parts();
        (result.map_err(Error::from).attach("Readv"), self.bufs)
    }

    fn error(self, e: Report<Error>) -> Self::Output {
        (Err(e), self.bufs)
    }
}

impl<T: BufferViewMut + Unpin> Op<Readv<T>> {
    pub fn readv(fd: &SharedFd, mut bufs: Vec<T>, offset: u64) -> Self {
        let iovecs = Readv::<T>::build_iovecs(&mut bufs);

        Op::submit(Readv {
            fd: fd.clone(),
            bufs,
            iovecs,
            offset,
        })
    }
}
