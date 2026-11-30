use std::io;

use io_uring::types::Fd;

use crate::io::{SharedFd, traits::Device};
use crate::op::Op;

pub struct File {
    fd: SharedFd,
}

impl File {
    pub async fn open(path: &str, flags: libc::c_int, mode: libc::mode_t) -> io::Result<Self> {
        let op = Op::open_at(Fd(libc::AT_FDCWD), path, flags, mode)?;

        let fd = op.await??;
        Ok(File { fd })
    }
}

impl Device for File {
    fn fd(&self) -> &SharedFd {
        &self.fd
    }
}
