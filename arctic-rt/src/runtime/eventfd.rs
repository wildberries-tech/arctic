use std::os::fd::{AsRawFd, FromRawFd, OwnedFd, RawFd};

use crate::io::SharedFd;

// Reserved user_data value identifying eventfd wakeup completions.
pub(super) const WAKEUP_TOKEN: u64 = u64::MAX;

pub(crate) struct EventFd {
    fd: SharedFd,
}

impl EventFd {
    pub(crate) fn new() -> Result<Self, std::io::Error> {
        let fd = unsafe { libc::eventfd(0, libc::EFD_CLOEXEC | libc::EFD_NONBLOCK) };

        if fd < 0 {
            return Err(std::io::Error::last_os_error());
        }

        Ok(Self {
            fd: SharedFd::from(unsafe { OwnedFd::from_raw_fd(fd) }),
        })
    }

    pub(crate) fn notify(&self) {
        static ONE: [u8; 8] = 1u64.to_le_bytes();
        static BUF: &[u8] = &ONE;

        // Best-effort write: the return value and all errors are ignored. A saturated
        // counter is already readable. No retry or error propagation is implemented.
        unsafe { libc::write(self.fd.as_raw_fd(), BUF.as_ptr() as *const _, BUF.len()) };
    }
}

impl AsRawFd for EventFd {
    fn as_raw_fd(&self) -> RawFd {
        self.fd.as_raw_fd()
    }
}
