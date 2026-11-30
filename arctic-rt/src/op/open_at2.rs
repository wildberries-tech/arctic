use std::ffi::CString;
use std::io;

use std::os::fd::{AsRawFd, FromRawFd, OwnedFd, RawFd};

use io_uring::squeue::Entry as Sqe;
use io_uring::types::{self, Fd};

use crate::io::SharedFd;
use crate::op::{CqeResult, Op, Operation};

pub(crate) struct OpenAt2 {
    dirfd: Fd,
    pathname: CString,
    how: types::OpenHow,
    file_index: Option<types::DestinationSlot>,
}

impl Operation for OpenAt2 {
    type Output = io::Result<SharedFd>;

    fn sqe(&mut self) -> Sqe {
        // TODO: Give how stable backing storage across moves and retain the directory
        // descriptor owner. This operation currently stores only its raw fd.
        io_uring::opcode::OpenAt2::new(self.dirfd, self.pathname.as_ptr(), &self.how)
            .file_index(self.file_index)
            .build()
    }

    fn complete(self, c: CqeResult) -> Self::Output {
        let (result, _) = c.into_parts();
        let fd = result? as RawFd;
        // A normal open returns an OS fd, but file_index requests a registered slot.
        // TODO: Handle registered-file results separately. Wrapping those as OwnedFd
        // can take ownership of an unrelated process descriptor.
        Ok(SharedFd::from(unsafe { OwnedFd::from_raw_fd(fd) }))
    }

    fn error(self, e: io::Error) -> Self::Output {
        Err(e)
    }
}

impl Op<OpenAt2> {
    pub(crate) fn open_at2(
        dirfd: &SharedFd,
        pathname: &str,
        how: types::OpenHow,
        file_index: Option<types::DestinationSlot>,
    ) -> io::Result<Self> {
        let cpath = CString::new(pathname)
            .map_err(|error| io::Error::new(io::ErrorKind::InvalidInput, error))?;

        Ok(Op::submit(OpenAt2 {
            dirfd: Fd(dirfd.as_raw_fd()),
            pathname: cpath,
            how,
            file_index,
        }))
    }
}
