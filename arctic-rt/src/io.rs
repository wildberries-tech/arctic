pub mod file;
pub mod iovec;
pub mod msg;
pub mod socket;
pub mod tcp;
pub mod traits;
pub mod udp;
pub mod unix_socket;

pub use self::file::File;
pub use self::tcp::{TcpListener, TcpStream};
pub use self::udp::{SendDatagram, Transmit, UdpSocket};

use std::fmt;
use std::os::fd::{AsFd, AsRawFd, BorrowedFd, OwnedFd, RawFd};
use std::sync::Arc;

#[derive(Clone, Debug)]
pub struct SharedFd {
    /// Shared descriptor ownership, including eventfd wakeups across threads.
    fd: Arc<OwnedFd>,
}

impl fmt::Display for SharedFd {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        write!(f, "{}", self.fd.as_raw_fd())
    }
}

impl From<OwnedFd> for SharedFd {
    fn from(value: OwnedFd) -> Self {
        Self {
            fd: Arc::new(value),
        }
    }
}

impl AsFd for SharedFd {
    fn as_fd(&self) -> BorrowedFd<'_> {
        self.fd.as_fd()
    }
}

impl AsRawFd for SharedFd {
    fn as_raw_fd(&self) -> RawFd {
        self.fd.as_raw_fd()
    }
}
