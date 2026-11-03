use std::pin::Pin;
use std::task::{Context, Poll};
use std::thread::ThreadId;

thread_local! {
    static THREAD_ID: ThreadId = std::thread::current().id();
}

/// Return this thread's ID without cloning the thread handle on each access.
#[inline]
pub(crate) fn current_thread_id() -> ThreadId {
    THREAD_ID.with(|id| *id)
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
