extern crate self as arctic_rt;

#[macro_use]
extern crate tracing;

pub mod buffer;
mod caps;
pub mod io;
pub mod op;
mod ring;
pub mod runtime;
pub mod sync;
mod task;
mod utils;

use std::error::Error as StdError;
use std::ffi::CStr;
use std::fmt;
use std::io::Error as IoError;
use std::result::Result as StdResult;

pub use arctic_macros::test;
pub use io_uring;

use crate::buffer::{FixedBuffer, SharedBufferRing};
pub use crate::task::JoinHandle;
pub use runtime::{Builder, IoUringOptions, Runtime, time};
pub use utils::yield_now;

pub fn spawn<F>(f: F) -> Result<JoinHandle<'static, F::Output>>
where
    F: Future + 'static,
    F::Output: 'static,
{
    runtime::with_current(|rt| rt.spawn(f)).flatten()
}

/// Spawn a task that may borrow non-`'static` data.
///
/// Dropping the returned handle cancels the task by dropping its future. This
/// does not create a scope that automatically bounds the lifetime of the task.
///
/// # Safety
///
/// The caller must keep every borrow held by the future or its output valid,
/// including during polling and destruction. Complete the task or drop its
/// handle before borrowed data expires or is accessed incompatibly with those
/// borrows. Any borrowed output must satisfy the same lifetime requirements.
///
/// Forgetting or leaking the handle does not cancel the task. In that case, the
/// caller must keep the task's borrows valid independently of the handle.
///
/// Calling this function requires an unsafe block, even for a `'static` future:
///
/// ```compile_fail,E0133
/// let _ = arctic_rt::spawn_scoped(async {});
/// ```
pub unsafe fn spawn_scoped<'a, F>(f: F) -> Result<JoinHandle<'a, F::Output>>
where
    F: Future + 'a,
    F::Output: 'a,
{
    runtime::with_current(|rt| {
        // SAFETY: The caller must uphold the scoped-spawn lifetime contract.
        unsafe { rt.spawn_scoped(f) }
    })
    .flatten()
}

pub fn acquire_fixed_buffer() -> Result<FixedBuffer> {
    runtime::with_current(|rt| rt.aquire_fixed_buffer())?
}

pub fn acquire_provided_group(size: usize) -> Result<SharedBufferRing> {
    runtime::with_current(|rt| rt.aquire_buffer_ring(size))?
}

pub fn errno() -> Errno {
    Errno(unsafe { *libc::__errno_location() })
}

pub fn block_on<F>(f: F) -> Result<F::Output>
where
    F: Future,
{
    let runtime = Runtime::builder().build()?;
    runtime.block_on(f)
}

#[derive(Clone, Copy, Debug)]
pub struct Errno(libc::c_int);

impl fmt::Display for Errno {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        let err = unsafe { CStr::from_ptr(libc::strerror(self.0)) };
        write!(f, "{} ({})", err.to_str().map_err(|_| fmt::Error)?, self.0)
    }
}

impl StdError for Errno {}

impl From<IoError> for Errno {
    fn from(err: IoError) -> Self {
        Self(err.raw_os_error().unwrap_or_default())
    }
}

impl From<Errno> for libc::c_int {
    fn from(errno: Errno) -> Self {
        errno.0
    }
}

pub type Result<T> = StdResult<T, Error>;

// TODO(metric): Map Error variants to stable, low-cardinality labels for error counters.
#[derive(Debug, thiserror::Error)]
#[non_exhaustive]
pub enum Error {
    #[error("No runtime in current thread")]
    NoRuntime,
    #[error("Failed to access the current runtime: {0}")]
    RuntimeAccess(#[from] std::thread::AccessError),
    #[error("I/O error: {0}")]
    Io(#[from] IoError),
    #[error("Failed to build io_uring: {0}")]
    BuildIoUring(#[source] IoError),
    #[error("Failed to build the scheduler: {0}")]
    BuildScheduler(#[source] IoError),
    #[error("Failed to wait for io_uring completions: {0}")]
    WaitIoUring(#[source] IoError),
    #[error("Failed to submit the runtime wakeup read: {0}")]
    SubmitWakeup(#[source] IoError),
    #[error("No pending operation for CQE user_data {0}")]
    MissingOperation(u64),
    #[error("No provided buffer group for CQE user_data {0}")]
    MissingProvidedBufferGroup(u64),
    #[error("Invalid completion list index {0}")]
    InvalidCompletionIndex(usize),
    #[error("Fixed buffers are disabled")]
    FixedBuffersDisabled,
    #[error("No fixed buffers are available")]
    FixedBuffersExhausted,
    #[error("Fixed buffer pool: {0}")]
    FixedBuffers(#[from] buffer::FixedBufferError),
    #[error("Failed to register fixed buffers: {0}")]
    RegisterFixedBuffers(#[source] IoError),
    #[error("Provided buffer pool: {0}")]
    ProvidedBuffers(#[from] buffer::ProvidedBufferError),
    #[error("Invalid buffer slice: {0}")]
    Slice(#[from] buffer::SliceError),
    #[error("Timer error: {0}")]
    Timer(#[from] time::TimerError),
    #[error("Timeout")]
    Timeout,
    #[error("Allocation failed")]
    AllocationFailed,
    #[error("Remote task panic: {0}")]
    RemoteTaskPanic(String),
    #[error("Task output is missing")]
    MissingTaskOutput,
    #[error("Task was shut down")]
    Shutdown,
    #[error("Already blocked on")]
    NestedBlockOn,
}

#[cfg(test)]
#[cfg(not(loom))]
mod tests {
    use std::rc::Rc;

    use super::{Runtime, spawn};

    #[test]
    fn test_spawn_runtime() {
        Runtime::builder()
            .build()
            .expect("runtime")
            .block_on(async {
                let result = spawn(async { 10 }).expect("spawn task");
                assert_eq!(result.await.expect("Ok"), 10);
            })
            .expect("block on future");
    }

    #[test]
    fn regular_and_scoped_tasks_preserve_outputs() {
        let rt = Runtime::builder().build().expect("runtime");
        let local = Rc::new(String::from("local"));
        let borrowed = String::from("borrowed");

        rt.block_on(async {
            let task_local = Rc::clone(&local);
            let regular = super::spawn(async move {
                super::yield_now().await;
                task_local
            })
            .expect("spawn");
            let direct = rt
                .spawn(async {
                    super::yield_now().await;
                    42
                })
                .expect("spawn directly");
            // SAFETY: `borrowed` outlives block_on, and this handle is awaited below.
            let scoped = unsafe {
                super::spawn_scoped(async {
                    super::yield_now().await;
                    borrowed.as_str()
                })
            }
            .expect("spawn scoped");
            // SAFETY: `borrowed` outlives block_on, and this handle is awaited below.
            let direct_scoped = unsafe {
                rt.spawn_scoped(async {
                    super::yield_now().await;
                    borrowed.len()
                })
            }
            .expect("spawn scoped directly");

            assert!(Rc::ptr_eq(&regular.await.expect("join"), &local));
            assert_eq!(direct.await.expect("join direct"), 42);
            assert_eq!(scoped.await.expect("join scoped"), borrowed.as_str());
            assert_eq!(
                direct_scoped.await.expect("join direct scoped"),
                borrowed.len()
            );
        })
        .expect("block on tasks");
    }
}
