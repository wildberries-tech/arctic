//! File I/O at explicit byte offsets.
//!
//! # Write a new file and read it back
//!
//! [`File::open`] takes Linux open flags and a creation mode. `O_EXCL` with
//! `O_CREAT` prevents this example from overwriting an existing file. Advance
//! the offset by the number of bytes actually transferred, not the buffer size.
//!
//! ```no_run
//! use std::io::{Error, ErrorKind};
//!
//! use arctic_rt::Result;
//! use arctic_rt::buffer::SliceTrait;
//! use arctic_rt::io::File;
//! use arctic_rt::io::traits::Device;
//! use arctic_rt::op::Op;
//!
//! fn main() -> Result<()> {
//!     arctic_rt::block_on(async {
//!         let flags = libc::O_RDWR | libc::O_CREAT | libc::O_EXCL | libc::O_CLOEXEC;
//!         let file = File::open("greeting.txt", flags, 0o600).await?;
//!         let mut pending = b"Hello, Arctic!".to_vec().slice(..)?;
//!         let mut offset = 0;
//!
//!         while !pending.is_empty() {
//!             let (result, chunk) = Op::write(file.fd(), pending, offset).await?;
//!             let len = result?;
//!
//!             if len == 0 {
//!                 return Err(Error::from(ErrorKind::WriteZero).into());
//!             }
//!
//!             offset += len as u64;
//!             pending = chunk.slice(len..)?;
//!         }
//!
//!         let mut buffer = pending.into_inner();
//!         let mut contents = Vec::new();
//!
//!         loop {
//!             let offset = contents.len() as u64;
//!             let (result, chunk) = Op::read(file.fd(), buffer, offset).await?;
//!             let len = result?;
//!
//!             if len == 0 {
//!                 break;
//!             }
//!
//!             contents.extend_from_slice(&chunk[..len]);
//!             buffer = chunk;
//!         }
//!
//!         assert_eq!(contents, b"Hello, Arctic!");
//!         Ok(())
//!     })?
//! }
//! ```
//!
//! Reading the bytes back does not guarantee durability. To flush the file
//! to storage, await [`Op::fsync`] and check both results.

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
