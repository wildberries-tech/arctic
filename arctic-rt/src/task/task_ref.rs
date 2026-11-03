use super::header::Header;
use std::{ops::Deref, ptr::NonNull, task::Waker};

/// An owning, type-erased reference to a task allocation.
///
/// Cloning increments `Header::refs`. Dropping releases that reference and calls
/// the destruction vtable when it was the last one. The allocation begins with a
/// `Header`, followed by the concrete future or output state.
///
/// # Access requirements
///
/// Reference counts and scheduling flags are atomic. Every access to the header
/// uses a shared reference. Interior-mutable local state and the task stage must
/// only be accessed through the runtime's serialized owner-thread paths.
#[derive(Debug)]
pub(crate) struct TaskRef {
    /// Pointer to the task header embedded as the first field of the task cell.
    pub(crate) header: NonNull<Header>,
}

impl TaskRef {
    /// Construct a `TaskRef` from a raw header pointer **without** modifying the refcount.
    ///
    /// This creates a `TaskRef` that assumes an existing strong reference is already
    /// accounted for in `Header::refs`. It adopts that reference rather than
    /// incrementing the count.
    ///
    /// # Safety
    /// The caller must guarantee all of the following:
    /// - `header` points to a valid `Header` embedded in a live task allocation.
    /// - The allocation is properly refcounted and this `TaskRef` corresponds to
    ///   an already-existing strong reference (i.e., `refs` already includes it).
    /// - Each wrapper that can run Drop adopts its own counted reference. A
    ///   borrowed `ManuallyDrop<TaskRef>` may share an existing reference only
    ///   while that reference remains alive.
    /// - The allocation remains valid for the entire lifetime of this `TaskRef`.
    ///
    /// # Misuse
    /// A borrowed wrapper must not run `Drop`: for example, the waker path uses
    /// `ManuallyDrop` while borrowing the waker's counted reference. A normal
    /// `TaskRef` must own the reference it releases.
    pub(crate) unsafe fn from_raw(header: NonNull<Header>) -> Self {
        Self { header }
    }

    /// Construct a new owning `TaskRef` from a raw header pointer by incrementing
    /// the reference count.
    ///
    /// This is equivalent to creating a new strong reference to the task (like `Arc::clone`),
    /// starting from a raw pointer.
    ///
    /// # Safety
    /// The caller must guarantee:
    /// - `header` points to a valid `Header` embedded in a live task allocation.
    /// - The allocation is still alive at the moment of the call (i.e., refcount > 0).
    ///
    /// Unlike `from_raw`, this function acquires a new counted reference, which
    /// the returned `TaskRef` releases on drop. Owner-thread requirements still
    /// apply to local task state.
    ///
    /// # Notes
    /// This should be used whenever creating a temporary handle from a raw pointer
    /// where ownership is not already guaranteed (e.g., when iterating intrusive lists).
    pub(crate) unsafe fn clone_from_raw(header: NonNull<Header>) -> Self {
        unsafe { header.as_ref().inc_ref() };
        Self { header }
    }

    /// Set local (owner-thread) flags.
    ///
    /// These are non-atomic and must only be mutated under the runtime's single-threaded
    /// ownership rules (typically by the executor thread responsible for this task).
    #[inline]
    pub(crate) fn set_flag(&mut self, flag: u8) {
        self.header().set_flag(flag);
    }

    /// Register/replace the join waiter's waker stored in the header.
    ///
    /// This is non-atomic state and is expected to be called by the joiner thread
    /// on the same owner thread that polls the task.
    #[inline]
    pub(crate) fn register_waiter(&mut self, waker: &Waker) {
        self.header().register(waker);
    }

    /// Read the task output through its vtable.
    ///
    /// The destination type must be exactly `Poll<Result<F::Output>>` for the task's
    /// concrete future `F`. The owner-thread caller supplies initialized storage.
    /// The vtable writes `Pending` when no output is available, or takes it once.
    #[inline]
    pub(crate) fn read_output<T>(&mut self, output: &mut T) {
        let header = self.header();
        unsafe {
            (header.vtable.read_output)(self.header, output as *mut T as *mut _);
        }
    }

    /// Drop join-handle state through the owner-thread vtable.
    ///
    /// This clears HANDLE/OUTPUT and discards an unconsumed output. A scoped task's
    /// future is also dropped and marked READY. The stored waiter is not cleared
    /// here. It is released when later woken or when the header is destroyed.
    #[inline]
    pub(crate) fn drop_join_handler(&mut self) {
        let header = self.header();
        unsafe {
            (header.vtable.drop_join_handler)(self.header);
        }
    }

    /// Poll the task on its owner thread and return whether it needs rescheduling.
    ///
    /// The caller must serialize access to the concrete future and uphold its pinning
    /// and lifetime requirements. Terminal task state is rejected by the vtable.
    #[inline]
    pub(crate) fn poll(&mut self) -> bool {
        let header = self.header();
        unsafe { (header.vtable.poll)(self.header) }
    }

    /// Wake/schedule the task for execution.
    ///
    /// This is the "fast path" that combines:
    /// - sticky notification (`try_notify`) to coalesce wake-ups,
    /// - enqueueing onto the owning scheduler only when necessary.
    ///
    /// Correctness relies on `Header::try_notify()` semantics:
    /// - returns `true` when a new notification requests enqueueing,
    /// - returns `false` if the task is `READY`, already `NOTIFIED`, or cannot enqueue
    ///   because it is currently `RUNNING`. A dead scheduler rejects new work.
    pub(crate) fn notify(&mut self) -> bool {
        if self.header().try_notify() {
            self.owner.enqueue(self);
            true
        } else {
            false
        }
    }

    pub(crate) fn shutdown(&mut self) {
        let header = self.header();
        unsafe { (header.vtable.shutdown)(self.header) };
    }

    #[inline]
    fn header(&self) -> &Header {
        // SAFETY: This counted reference keeps the header allocation alive.
        unsafe { self.header.as_ref() }
    }

    /// Clone this reference by incrementing the manual refcount.
    #[inline]
    fn clone_ref(&self) -> Self {
        self.header().inc_ref();
        Self {
            header: self.header,
        }
    }
}

impl Deref for TaskRef {
    type Target = Header;

    fn deref(&self) -> &Self::Target {
        self.header()
    }
}

impl Clone for TaskRef {
    fn clone(&self) -> Self {
        self.clone_ref()
    }
}

impl Drop for TaskRef {
    fn drop(&mut self) {
        // End the shared header borrow before the vtable frees the allocation.
        let destroy = {
            let header = self.header();
            header.dec_ref().then_some(header.vtable.destroy)
        };

        if let Some(destroy) = destroy {
            // SAFETY: This reference released the last count and owns destruction.
            unsafe { destroy(self.header) };
        }
    }
}
