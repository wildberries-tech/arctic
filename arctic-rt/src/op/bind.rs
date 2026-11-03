use std::net::SocketAddr;
use std::os::fd::AsRawFd;
use std::pin::Pin;

use error_stack::{Report, ResultExt};
use io_uring::squeue::Entry as Sqe;
use io_uring::types::Fd;
use socket2::SockAddr;

use crate::io::SharedFd;
use crate::op::{CqeResult, Op, Operation};
use crate::{Error, Result};

pub struct Bind {
    fd: SharedFd,
    addr: Pin<Box<SockAddr>>,
}

impl Operation for Bind {
    type Output = Result<()>;

    fn sqe(&mut self) -> Sqe {
        let ptr = self.addr.as_ptr() as *const libc::sockaddr;
        io_uring::opcode::Bind::new(Fd(self.fd.as_raw_fd()), ptr, self.addr.len()).build()
    }

    fn complete(self, c: CqeResult) -> Self::Output {
        let (result, _) = c.into_parts();
        let _ = result.map_err(Error::from).attach("Bind")?;
        Ok(())
    }

    fn error(self, e: Report<Error>) -> Self::Output {
        Err(e)
    }
}

impl Op<Bind> {
    pub fn bind(fd: &SharedFd, addr: SocketAddr) -> Self {
        Op::submit(Bind {
            fd: fd.clone(),
            addr: Box::pin(addr.into()),
        })
    }
}
