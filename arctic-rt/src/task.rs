//! Tasks executed by the local executor and handles used to await their results.
//!
//! `spawn` returns `Result<JoinHandle<'static, _>>`. Unsafe `spawn_scoped` allows
//! borrowed futures and ties its handle to the borrowed lifetime.
//! Its caller must keep borrows valid even when a handle is forgotten or leaked.
//! A `RawTask` stores the future and task header in one allocation. The owning
//! executor thread polls the future and drops its thread-local state.
//!
//! Wakers can be used from other threads. They notify the owning `Scheduler`, while
//! atomic READY, NOTIFIED and RUNNING flags coordinate scheduling. Repeated wakes
//! are coalesced. A wake during polling requests a later poll on the owner thread.
//!
//! `JoinHandle` is local to its thread and is the sole consumer of `Result<T>`.
//! Panics raised while polling a task become `Error::RemoteTaskPanic`.
//!
//! Dropping a normal handle detaches the task. Dropping a scoped handle discards
//! its future and prevents later polling. Runtime shutdown drops remaining task
//! state. A retained join handle then reports an internal shutdown error. The
//! `header` and `raw` modules describe scheduling and reference-count invariants.

mod handler;
mod header;
mod list;
mod raw;
mod task_ref;

pub use handler::JoinHandle;
pub(crate) use header::Header;
pub(crate) use list::List;
pub(crate) use raw::RawTask;
pub(crate) use task_ref::TaskRef;
