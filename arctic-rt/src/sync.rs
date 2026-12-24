//! Notifications between tasks on the same or different Arctic runtimes.
//!
//! Each worker runs its own single-threaded runtime. A task on one worker can
//! call [`Event::notify`] to wake a task awaiting an [`EventListener`] on
//! another worker. The waiting task resumes on its original thread, so it can
//! keep `!Send` state across the await. If that worker is parked in `io_uring`,
//! the scheduler wakes it through `eventfd`.
//!
//! # Waking a task on another worker
//!
//! [`Event::listen`] registers a listener immediately. Create it before the
//! other worker can call `notify`. A notification sent before registration is
//! lost if there are no listeners, but a registered listener can receive it
//! even before the first poll.
//!
//! ```
//! use std::thread;
//!
//! use arctic_rt::sync::Event;
//! use arctic_rt::{Result, block_on, spawn};
//!
//! fn main() -> Result<()> {
//!     let event = Event::new();
//!     let listener = event.listen();
//!
//!     let worker = thread::spawn(move || {
//!         block_on(async move {
//!             let task = spawn(async move {
//!                 listener.await;
//!                 println!("Worker received the notification");
//!             })?;
//!
//!             task.await
//!         })?
//!     });
//!
//!     block_on(async move {
//!         let task = spawn(async move {
//!             event.notify(1);
//!         })?;
//!
//!         task.await
//!     })??;
//!
//!     worker.join().expect("worker thread panicked")
//! }
//! ```
//!
//! # When to notify another worker
//!
//! - **Shared connection pool.** When a worker returns a connection, notify
//!   one waiter so it can try to acquire an available connection.
//! - **Shared work queue.** After pushing a job, wake an idle consumer.
//! - **Graceful shutdown.** Set a shared shutdown flag, then call
//!   `event.notify(usize::MAX)` to wake all current listeners.
//!
//! An event signals that shared state may have changed. It does not reserve a
//! connection or carry a job. For a shared pool, register a fresh listener
//! before checking the pool on each iteration. If no connection is available,
//! release the pool lock, await the listener, and retry. This avoids missing a
//! return between checking the pool and starting to wait.

pub use event_listener::{Event, EventListener};

#[cfg(all(test, loom))]
pub(crate) use loom::{sync::*, thread};

#[cfg(not(all(test, loom)))]
pub(crate) use std::sync::*;

#[cfg(all(test, loom))]
macro_rules! cas {
    ($a:expr, $e:expr, $n:expr, $succ:expr, $fail:expr) => {
        $a.compare_exchange($e, $n, $succ, $fail)
    };
}

#[cfg(not(all(test, loom)))]
macro_rules! cas {
    ($a:expr, $e:expr, $n:expr, $succ:expr, $fail:expr) => {
        $a.compare_exchange_weak($e, $n, $succ, $fail)
    };
}

pub(crate) use cas;
