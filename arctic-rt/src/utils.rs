use std::cell::Cell;
use std::pin::Pin;
use std::task::{Context, Poll};
use std::thread::ThreadId;

thread_local! {
    static THREAD_ID: Cell<Option<ThreadId>> = const { Cell::new(None) };
}

/// Return this thread's ID and cache it before creating a scheduler.
#[inline]
pub(crate) fn current_thread_id() -> ThreadId {
    THREAD_ID.with(|cached| {
        cached.get().unwrap_or_else(|| {
            let id = std::thread::current().id();
            cached.set(Some(id));
            id
        })
    })
}

/// Read the cached ID without accessing the thread handle during a wake.
#[inline]
pub(crate) fn cached_current_thread_id() -> Option<ThreadId> {
    THREAD_ID.try_with(Cell::get).ok().flatten()
}

pub async fn yield_now() {
    YieldNow::default().await;
}

#[derive(Debug, Default)]
struct YieldNow {
    has_yielded: bool,
}

impl Future for YieldNow {
    type Output = ();

    fn poll(mut self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<()> {
        if self.has_yielded {
            return Poll::Ready(());
        }

        cx.waker().wake_by_ref();
        self.has_yielded = true;
        Poll::Pending
    }
}
