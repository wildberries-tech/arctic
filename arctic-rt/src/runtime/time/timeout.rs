use std::{
    pin::Pin,
    task::{Context, Poll},
    time::Duration,
};

use pin_project_lite::pin_project;

use crate::{Result, time::Timer};

pub trait TimeoutExt: Future {
    fn timeout(self, after: Duration) -> Result<Timeout<Self>>
    where
        Self: Sized,
    {
        Ok(Timeout {
            future: self,
            timer: Timer::after(after)?,
        })
    }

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
