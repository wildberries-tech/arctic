use std::num::NonZeroU32;
use std::time::Duration;

/// Options for the io_uring instance owned by a runtime.
///
/// Pass these to [`super::Builder::io_uring`].
#[derive(Clone, Debug, Eq, PartialEq)]
pub struct IoUringOptions {
    /// Requested submission-queue entries. The kernel validates and rounds the size.
    /// Defaults to 1024. `cqsize` controls an explicit completion-queue size.
    pub buffer_entries: NonZeroU32,

    /// Optional completion-queue size, passed to `setup_cqsize`.
    /// Kernel size restrictions apply. Omission keeps the kernel's default size.
    pub cqsize: Option<u32>,

    /// Enable SQPOLL with this idle timeout, converted to milliseconds.
    /// Omission disables SQPOLL. It cannot be combined with `coop_taskrun`,
    /// `taskrun_flag` or `defer_taskrun`.
    pub sqpoll: Option<Duration>,

    /// Continue submitting the batch after an SQE fails. Defaults to false.
    pub submit_all: bool,

    /// Enable cooperative completion task work and `taskrun_flag`.
    /// Cannot be combined with SQPOLL. Defaults to false.
    pub coop_taskrun: bool,

    /// Expose pending task work through the submission queue's task-run flag.
    /// Requires cooperative or deferred mode, where the builder enables it
    /// automatically. Defaults to false. Invalid flag combinations reach the kernel.
    pub taskrun_flag: bool,

    /// Defer completion task work until an enter call requests events.
    /// The builder also enables `single_issuer` and `taskrun_flag`. Defaults to false.
    pub defer_taskrun: bool,

    /// Declare a single submitting task. With SQPOLL this is the kernel polling
    /// thread, so it does not restrict callers to one userspace thread. Defaults to false.
    pub single_issuer: bool,
}

impl IoUringOptions {
    pub const fn default_uring_buffer_entries() -> NonZeroU32 {
        NonZeroU32::new(1024).expect("non-zero")
    }
}

impl Default for IoUringOptions {
    fn default() -> Self {
        Self {
            buffer_entries: Self::default_uring_buffer_entries(),
            sqpoll: None,
            cqsize: None,
            submit_all: false,
            coop_taskrun: false,
            taskrun_flag: false,
            defer_taskrun: false,
            single_issuer: false,
        }
    }
}
