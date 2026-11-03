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
