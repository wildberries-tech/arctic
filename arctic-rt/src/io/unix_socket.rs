use std::ffi::CString;
use std::io;
use std::os::fd::AsRawFd;
use std::os::unix::ffi::OsStrExt;
use std::os::unix::net::SocketAddr;
use std::path::Path;

use crate::io::{SharedFd, traits::Device};
use crate::op::Op;

#[derive(Clone, Debug)]
pub struct UnixSocket {
    fd: SharedFd,
    path: Option<CString>,
}

impl UnixSocket {
    pub(crate) fn new(fd: SharedFd) -> Self {
        Self { fd, path: None }
    }

    pub async fn build(path: impl AsRef<Path>) -> io::Result<Self> {
        let path_c = CString::new(path.as_ref().as_os_str().as_bytes())
            .map_err(|error| io::Error::new(io::ErrorKind::InvalidInput, error))?;

        let fd = Op::socket(libc::AF_UNIX, libc::SOCK_STREAM | libc::SOCK_CLOEXEC, 0).await??;

        Ok(Self {
            fd,
            path: Some(path_c),
        })
    }

    pub async fn bind(&self) -> io::Result<()> {
        let Some(path) = &self.path else {
            return Err(io::Error::other("Cannot bind an accepted Unix socket"));
        };

        unsafe { libc::unlink(path.as_ptr()) };

        let mut addr: libc::sockaddr_un = unsafe { std::mem::zeroed() };
        addr.sun_family = libc::AF_UNIX as libc::sa_family_t;
        let path_bytes = path.as_bytes_with_nul();

        if path_bytes.len() > addr.sun_path.len() {
            return Err(io::Error::new(
                io::ErrorKind::InvalidInput,
                "Unix socket path is too long for sockaddr_un",
            ));
        }

        unsafe {
            std::ptr::copy_nonoverlapping(
                path_bytes.as_ptr() as *const libc::c_char,
                addr.sun_path.as_mut_ptr(),
                path_bytes.len(),
            );
        }

        let addr_len =
            (std::mem::size_of::<libc::sa_family_t>() + path_bytes.len()) as libc::socklen_t;

        let bind_res = unsafe {
            libc::bind(
                self.fd.as_raw_fd(),
                &addr as *const libc::sockaddr_un as *const libc::sockaddr,
                addr_len,
            )
        };

        if bind_res < 0 {
            return Err(io::Error::last_os_error());
        }

        Ok(())
    }

    pub async fn listen(&self, backlog_len: libc::c_int) -> io::Result<()> {
        let code = unsafe { libc::listen(self.fd.as_raw_fd(), backlog_len) };
        if code != 0 {
            return Err(io::Error::last_os_error());
        }
        Ok(())
    }

    pub async fn accept(&self) -> io::Result<(UnixSocket, Option<SocketAddr>)> {
        Op::accept_unix(&self.fd).await.flatten()
    }
}

impl Drop for UnixSocket {
    fn drop(&mut self) {
        if let Some(path) = self.path.take() {
            unsafe { libc::unlink(path.as_ptr()) };
        }
    }
}

impl Device for UnixSocket {
    fn fd(&self) -> &SharedFd {
        &self.fd
    }
}
