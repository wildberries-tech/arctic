use std::io;
use std::os::fd::AsRawFd;

use error_stack::{Report, ResultExt};
use io_uring::{squeue::Entry as Sqe, types};

use crate::buffer::{BufferView, FixedBuffer};
use crate::io::SharedFd;
use crate::op::{CqeResult, Op, Operation};
use crate::{Error, Result};

pub const IORING_SEND_ZC_REPORT_USAGE: u16 = 8;
pub const IORING_NOTIF_USAGE_ZC_COPIED: i32 = i32::MIN;

/// One zero-copy send, completed after the kernel releases its buffers.
/// A CQE with `MORE` announces a later notification for the same send.
pub struct SendZc<T: BufferView> {
    fd: SharedFd,
    buf: T,
    flags: i32,
    zc_flags: u16,

    idx: Option<u16>,
    bytes: usize,
    last_error: Option<io::Error>,
}

impl<T: BufferView + Unpin> Operation for SendZc<T> {
    type Output = (Result<usize>, T);

    fn sqe(&mut self) -> Sqe {
        io_uring::opcode::SendZc::new(
            types::Fd(self.fd.as_raw_fd()),
            self.buf.as_ptr(),
            self.buf.init() as u32,
        )
        .flags(self.flags)
        .zc_flags(self.zc_flags)
        .buf_index(self.idx)
        .build()
    }

    fn complete(self, c: CqeResult) -> Self::Output {
        // When usage reporting is enabled, the notification reports copy fallback.
        match c.notif {
            Some(v) if v == IORING_NOTIF_USAGE_ZC_COPIED => tracing::trace!("data was copied"),
            Some(_) => tracing::trace!("data wasn't copied"),
            _ => {}
        }

        // Preserve any error received in an earlier CQE.
        if let Some(err) = self.last_error {
            return (Err(Error::from(err)).attach("SendZc"), self.buf);
        }

        // Notifications contribute zero bytes. An ordinary final CQE contributes its
        // result in addition to bytes accumulated from intermediate completions.
        let (result, _) = c.into_parts();

        let result = result
            .map(|n| n + self.bytes)
            .map_err(Error::from)
            .attach("SendZc");

        (result, self.buf)
    }

    fn intermediate(&mut self, cqe: CqeResult) {
        match cqe.result {
            Ok(r) => self.bytes += r,
            Err(e) => self.last_error = Some(e),
        }
    }

    fn error(self, e: Report<Error>) -> Self::Output {
        (Err(e), self.buf)
    }
}

impl<T: BufferView + Unpin> Op<SendZc<T>> {
    pub fn send_zc(fd: &SharedFd, buf: T, flags: i32, zc_flags: u16) -> Self {
        Op::submit(SendZc {
            fd: fd.clone(),
            buf,
            flags,
            zc_flags,
            idx: None,
            bytes: 0,
            last_error: None,
        })
    }
}

impl<T: BufferView<Buffer = FixedBuffer> + Unpin> Op<SendZc<T>> {
    pub fn send_zc_fixed(fd: &SharedFd, buf: T, flags: i32, zc_flags: u16) -> Self {
        let idx = Some(buf.buffer().idx());
        Op::submit(SendZc {
            fd: fd.clone(),
            buf,
            flags,
            zc_flags,
            idx,
            bytes: 0,
            last_error: None,
        })
    }
}
