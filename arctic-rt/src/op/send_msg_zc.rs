use std::io;
use std::os::fd::AsRawFd;

use io_uring::squeue::Entry as Sqe;
use io_uring::types;

use crate::buffer::BufferView;
use crate::io::SharedFd;
use crate::io::msg::MsgHdr;
use crate::op::send_zc::IORING_NOTIF_USAGE_ZC_COPIED;
use crate::op::{CqeResult, Op, Operation};

/// One zero-copy send, completed after the kernel releases its buffers.
/// A CQE with `MORE` announces a later notification for the same send.
pub struct SendMsgZc<T> {
    fd: SharedFd,
    msg: MsgHdr<T>,
    flags: u32,
    ioprio: u16,
    bytes: usize,
    last_error: Option<io::Error>,
}

impl<T: BufferView + Unpin> Operation for SendMsgZc<T> {
    type Output = (io::Result<usize>, MsgHdr<T>);

    fn sqe(&mut self) -> Sqe {
        io_uring::opcode::SendMsgZc::new(types::Fd(self.fd.as_raw_fd()), self.msg.as_ref())
            .flags(self.flags)
            .ioprio(self.ioprio)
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
            return (Err(err), self.msg);
        }

        // Notifications contribute zero bytes. An ordinary final CQE contributes its
        // result in addition to bytes accumulated from intermediate completions.
        let (result, _) = c.into_parts();

        let result = result.map(|n| n + self.bytes);

        (result, self.msg)
    }

    fn intermediate(&mut self, cqe: CqeResult) {
        match cqe.result {
            Ok(r) => self.bytes += r,
            Err(e) => self.last_error = Some(e),
        }
    }

    fn error(self, e: io::Error) -> Self::Output {
        (Err(e), self.msg)
    }
}

impl<T: BufferView + Unpin> Op<SendMsgZc<T>> {
    pub fn send_msg_zc(fd: &SharedFd, msg: MsgHdr<T>, flags: u32, ioprio: u16) -> Self {
        Op::submit(SendMsgZc {
            fd: fd.clone(),
            msg,
            flags,
            ioprio,
            bytes: 0,
            last_error: None,
        })
    }
}
