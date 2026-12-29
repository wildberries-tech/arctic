use std::cell::Cell;
use std::future::{pending, poll_fn, ready};
use std::rc::Rc;
use std::task::{Poll, Waker};

use futures::channel::{mpsc, oneshot};
use futures::future::{AbortHandle, Abortable};
use futures::{SinkExt, StreamExt};

use super::Spawn;
use super::metrics::{Measurement, Sample, report};

const TASK_COUNTS: [usize; 5] = [1, 32, 256, 1024, 10_000];
const ROUND_TRIPS: usize = 4096;

pub async fn run(name: &str, ex: &impl Spawn) {
    for tasks in TASK_COUNTS {
        report(name, &format!("spawn/{tasks}"), tasks, |mem| {
            spawn(ex, tasks, mem, false)
        })
        .await;

        report(name, &format!("spawn_join/{tasks}"), tasks, |mem| {
            spawn(ex, tasks, mem, true)
        })
        .await;

        // Amortize the gate and joins even with a single worker.
        let steps = 4096_usize.div_ceil(tasks).max(32);

        report(name, &format!("yield/{tasks}"), tasks * steps, |mem| {
            wake(ex, tasks, steps, mem)
        })
        .await;

        report(name, &format!("wakeup/{tasks}"), tasks, |mem| {
            wake(ex, tasks, 0, mem)
        })
        .await;

        cancellation(name, ex, tasks).await;
    }

    report(name, "ping_pong_waker", ROUND_TRIPS, |mem| {
        ping_pong_waker(ex, mem)
    })
    .await;

    report(name, "ping_pong_channel", ROUND_TRIPS, |mem| {
        ping_pong_channel(ex, mem)
    })
    .await;
}

async fn spawn(ex: &impl Spawn, tasks: usize, memory: bool, join: bool) -> Sample {
    let mut handles = Vec::with_capacity(tasks);
    let measurement = Measurement::start(memory);

    for _ in 0..tasks {
        handles.push(ex.spawn(ready(())));
    }

    if !join {
        let sample = measurement.finish();

        for handle in handles {
            handle.await;
        }

        return sample;
    }

    for handle in handles.drain(..) {
        handle.await;
    }
    measurement.finish()
}

// Single-threaded, single waiter. A signal sent before wait() is retained.
#[derive(Default)]
struct Signal {
    set: Cell<bool>,
    waiter: Cell<Option<Waker>>,
}

impl Signal {
    fn notify(&self) {
        self.set.set(true);
        if let Some(waker) = self.waiter.take() {
            waker.wake();
        }
    }

    async fn wait(&self) {
        poll_fn(|cx| {
            if self.set.replace(false) {
                return Poll::Ready(());
            }
            self.waiter.set(Some(cx.waker().clone()));
            Poll::Pending
        })
        .await
    }
}

async fn parked<S, F: Future<Output = ()> + 'static>(
    ex: &impl Spawn,
    tasks: usize,
    memory: bool,
    prepare: impl Fn() -> (S, F),
    release: impl Fn(&S),
) -> Sample {
    let mut handles = Vec::with_capacity(tasks);
    let mut controls = Vec::with_capacity(tasks);
    let mut ready = Vec::with_capacity(tasks);

    for _ in 0..tasks {
        let (tx, rx) = oneshot::channel();
        ready.push(rx);
        let (control, work) = prepare();
        controls.push(control);

        handles.push(ex.spawn(async move {
            // The local controller cannot resume until work returns Pending.
            tx.send(()).unwrap();
            work.await;
        }));
    }

    for rx in ready {
        rx.await.expect("worker failed before measurement");
    }

    let measurement = Measurement::start(memory);

    for control in &controls {
        release(control);
    }

    for handle in handles.drain(..) {
        handle.await;
    }

    measurement.finish()
}

async fn wake(ex: &impl Spawn, tasks: usize, steps: usize, memory: bool) -> Sample {
    parked(
        ex,
        tasks,
        memory,
        || {
            let signal = Rc::new(Signal::default());

            (signal.clone(), async move {
                signal.wait().await;

                for _ in 0..steps {
                    futures_lite::future::yield_now().await;
                }
            })
        },
        |signal| signal.notify(),
    )
    .await
}

async fn cancellation(name: &str, ex: &impl Spawn, tasks: usize) {
    report(name, &format!("cancellation/{tasks}"), tasks, |mem| {
        cancel_abortable(ex, tasks, mem)
    })
    .await;

    if name == "arctic" {
        report(name, &format!("cancel_scoped/{tasks}"), tasks, |mem| {
            cancel_scoped(tasks, mem)
        })
        .await;
    }
}

async fn cancel_abortable(ex: &impl Spawn, tasks: usize, memory: bool) -> Sample {
    parked(
        ex,
        tasks,
        memory,
        || {
            let (abort, registration) = AbortHandle::new_pair();
            let task = Abortable::new(pending::<()>(), registration);
            (abort, async move { assert!(task.await.is_err()) })
        },
        AbortHandle::abort,
    )
    .await
}

async fn cancel_scoped(tasks: usize, memory: bool) -> Sample {
    let live = Rc::new(());
    let mut handles = Vec::with_capacity(tasks);
    let mut parked = Vec::with_capacity(tasks);

    for _ in 0..tasks {
        let (tx, rx) = oneshot::channel();
        parked.push(rx);
        let guard = live.clone();

        let task = async move {
            tx.send(()).unwrap();
            pending::<()>().await;
            drop(guard);
        };

        // SAFETY: the future owns all its data and its output is (), both 'static.
        handles.push(unsafe { arctic_rt::spawn_scoped(task) }.unwrap());
    }

    for rx in parked {
        rx.await.unwrap();
    }

    assert_eq!(Rc::strong_count(&live), tasks + 1);
    let measurement = Measurement::start(memory);
    handles.clear();
    let sample = measurement.finish();

    assert_eq!(
        Rc::strong_count(&live),
        1,
        "scoped futures survived handle drop"
    );

    sample
}

async fn ping_pong(
    ex: &impl Spawn,
    memory: bool,
    mut request: impl AsyncFnMut() + 'static,
    mut reply: impl AsyncFnMut() + 'static,
) -> Sample {
    let server = ex.spawn(async move {
        for _ in 0..=ROUND_TRIPS {
            reply().await;
        }
    });

    let (tx, rx) = oneshot::channel();

    let client = ex.spawn(async move {
        // First round parks the peer before starting the clock.
        request().await;
        let measurement = Measurement::start(memory);

        for _ in 0..ROUND_TRIPS {
            request().await;
        }

        assert!(tx.send(measurement.finish()).is_ok());
    });

    client.await;
    server.await;
    rx.await.expect("task result")
}

async fn ping_pong_waker(ex: &impl Spawn, memory: bool) -> Sample {
    let pair = Rc::new((Signal::default(), Signal::default()));
    let peer = pair.clone();

    ping_pong(
        ex,
        memory,
        async move || {
            pair.0.notify();
            pair.1.wait().await;
        },
        async move || {
            peer.0.wait().await;
            peer.1.notify();
        },
    )
    .await
}

async fn ping_pong_channel(ex: &impl Spawn, memory: bool) -> Sample {
    let (mut request_tx, mut request_rx) = mpsc::channel(1);
    let (mut reply_tx, mut reply_rx) = mpsc::channel(1);

    ping_pong(
        ex,
        memory,
        async move || {
            request_tx.send(()).await.expect("request channel closed");
            reply_rx.next().await.expect("reply channel closed");
        },
        async move || {
            request_rx.next().await.expect("request channel closed");
            reply_tx.send(()).await.expect("reply channel closed");
        },
    )
    .await
}
