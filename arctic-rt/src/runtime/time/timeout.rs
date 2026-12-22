use std::{
    pin::Pin,
    task::{Context, Poll},
    time::Duration,
};

use pin_project_lite::pin_project;

use crate::{time::Timer, Result};

/// Adds time limits to all futures.
///
/// Use [`timeout`](Self::timeout) for a fixed limit or
/// [`maybe_timeout`](Self::maybe_timeout) for an optional one.
/// Both return a [`Timeout`] that polls the wrapped future first. If both
/// the future and the timer are ready, the future's output wins.
///
/// Awaiting the timeout yields `Some(output)` when the future completes.
/// It yields `None` if the future is still pending when the timer expires
/// or reports an error.
///
/// # Example
///
/// ```
/// use std::time::Duration;
///
/// use arctic_rt::time::TimeoutExt;
/// use arctic_rt::{Result, block_on};
///
/// fn main() -> Result<()> {
///     block_on(async {
///         let request = async { 42 };
///         let reply = request.timeout(Duration::from_secs(1))?.await;
///         assert_eq!(reply, Some(42));
///         Ok(())
///     })?
/// }
/// ```
pub trait TimeoutExt: Future {
    /// Sets a time limit measured from this call, not from the first poll.
    /// The timer cannot interrupt a running poll of the wrapped future.
    ///
    /// # Errors
    ///
    /// Returns an error if [`Timer::after`] cannot represent the deadline
    /// or there is no accessible runtime on this thread.
    ///
    /// # Example
    ///
    /// ```
    /// use std::future::pending;
    /// use std::time::Duration;
    ///
    /// use arctic_rt::time::TimeoutExt;
    /// use arctic_rt::{Result, block_on};
    ///
    /// fn main() -> Result<()> {
    ///     block_on(async {
    ///         let reply = pending::<u32>().timeout(Duration::from_millis(10))?.await;
    ///         assert_eq!(reply, None);
    ///         Ok(())
    ///     })?
    /// }
    /// ```
    fn timeout(self, after: Duration) -> Result<Timeout<Self>>
    where
        Self: Sized,
    {
        Ok(Timeout {
            future: self,
            timer: Timer::after(after)?,
        })
    }

    /// Applies an optional time limit.
    ///
    /// `Some(duration)` behaves like [`timeout`](Self::timeout). With `None`,
    /// the timer is disabled and the future can run to completion without a
    /// deadline. Its output is still wrapped in `Some`.
    ///
    /// # Errors
    ///
    /// With `Some(duration)`, returns the same errors as [`timeout`](Self::timeout).
    /// With `None`, construction always succeeds, even outside a runtime.
    ///
    /// # Example
    ///
    /// ```
    /// use arctic_rt::time::TimeoutExt;
    /// use arctic_rt::{Result, block_on};
    ///
    /// fn main() -> Result<()> {
    ///     let request = async { 42 }.maybe_timeout(None)?;
    ///     let reply = block_on(request)?;
    ///     assert_eq!(reply, Some(42));
    ///     Ok(())
    /// }
    /// ```
    fn maybe_timeout(self, after: Option<Duration>) -> Result<Timeout<Self>>
    where
        Self: Sized,
    {
        let timer = match after {
            Some(after) => Timer::after(after)?,
            None => Timer::never(),
        };
        Ok(Timeout {
            future: self,
            timer,
        })
    }
}

impl<Fut: Future> TimeoutExt for Fut {}

pin_project! {
    pub struct Timeout<F> {
        #[pin]
        future: F,
        #[pin]
        timer: Timer,
    }
}

impl<Fut: Future> Future for Timeout<Fut> {
    type Output = Option<Fut::Output>;

    fn poll(self: Pin<&mut Self>, cx: &mut Context) -> Poll<Self::Output> {
        let this = self.project();

        // Poll the inner future first: if both it and the timer are ready, its output wins.
        if let Poll::Ready(output) = this.future.poll(cx) {
            return Poll::Ready(Some(output));
        }

        // Any ready timer result, including an error, ends the timeout with None.
        if this.timer.poll(cx).is_ready() {
            return Poll::Ready(None);
        }

        Poll::Pending
    }
}
