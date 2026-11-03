use std::future::Future;
use std::net::TcpStream;

use super::tcp::BenchStream;

const EVENT_INTERVAL: usize = 61;
const SQ_ENTRIES: u32 = 1024;
const CQ_ENTRIES: u32 = 2048;

#[derive(Clone, Copy, PartialEq)]
pub enum Profile {
    Defaults,
    Matched,
}

impl Profile {
    pub fn from_env() -> Self {
        match std::env::var("RUNTIME_BENCH_PROFILE").as_deref() {
            Ok("defaults") => Self::Defaults,
            Ok("matched") | Err(std::env::VarError::NotPresent) => Self::Matched,
            other => panic!("invalid RUNTIME_BENCH_PROFILE: {other:?}; use defaults or matched"),
        }
    }

    pub fn name(self) -> &'static str {
        match self {
            Self::Defaults => "defaults",
            Self::Matched => "matched",
        }
    }
}

pub trait BenchRuntime: Sized {
    const NAME: &'static str;
    type Stream: BenchStream;

    fn block_on<F: Future>(&self, future: F) -> F::Output;
    fn spawn<F: Future + 'static>(future: F) -> impl Future<Output = F::Output>
    where
        F::Output: 'static;
    fn stream(stream: TcpStream) -> Self::Stream;
}

pub struct Arctic(arctic_rt::Runtime);

impl Arctic {
    pub fn new(profile: Profile) -> Self {
        let mut io_uring = arctic_rt::IoUringOptions::default();
        let wake_batch_size = if profile == Profile::Matched {
            io_uring.buffer_entries = SQ_ENTRIES.try_into().unwrap();
            io_uring.cqsize = Some(CQ_ENTRIES);
            EVENT_INTERVAL
        } else {
            0
        };
        eprintln!(
            "Arctic: wake_batch_size={}, SQ={}, CQ={:?}, SQPOLL=off",
            wake_batch_size, io_uring.buffer_entries, io_uring.cqsize
        );
        Self(
            arctic_rt::Builder::new()
                .wake_batch_size(wake_batch_size)
                .io_uring(io_uring)
                .build()
                .expect("build Arctic io_uring"),
        )
    }
}

impl BenchRuntime for Arctic {
    const NAME: &'static str = "arctic";
    type Stream = arctic_rt::io::SharedFd;

    fn block_on<F: Future>(&self, future: F) -> F::Output {
        self.0.block_on(future).expect("Arctic block_on")
    }

    fn spawn<F: Future + 'static>(future: F) -> impl Future<Output = F::Output>
    where
        F::Output: 'static,
    {
        let handle = arctic_rt::spawn(future).expect("Arctic spawn");
        async move { handle.await.expect("Arctic task failed") }
    }

    fn stream(stream: TcpStream) -> Self::Stream {
        stream.set_nonblocking(false).unwrap();
        std::os::fd::OwnedFd::from(stream).into()
    }
}

pub struct Compio(compio::runtime::Runtime);

impl Compio {
    pub fn new(profile: Profile) -> Self {
        let mut builder = compio::runtime::RuntimeBuilder::new();
        let mut driver = compio::driver::ProactorBuilder::new();
        driver.driver_type(compio::driver::DriverType::IoUring);
        if profile == Profile::Matched {
            driver.capacity(SQ_ENTRIES).cqsize(CQ_ENTRIES);
            driver
                .single_issuer(false)
                .coop_taskrun(false)
                .taskrun_flag(false)
                .defer_taskrun(false);
            builder.event_interval(EVENT_INTERVAL);
        }
        builder.with_proactor(driver);
        let runtime = builder.build().expect("build compio io_uring");
        assert_eq!(
            runtime.driver_type(),
            compio::driver::DriverType::IoUring,
            "compio must not fall back to polling in this benchmark"
        );
        eprintln!("compio: io_uring, profile={}, SQPOLL=off", profile.name());
        Self(runtime)
    }
}

impl BenchRuntime for Compio {
    const NAME: &'static str = "compio";
    type Stream = compio::net::TcpStream;

    fn block_on<F: Future>(&self, future: F) -> F::Output {
        self.0.block_on(future)
    }

    fn spawn<F: Future + 'static>(future: F) -> impl Future<Output = F::Output>
    where
        F::Output: 'static,
    {
        let handle = compio::runtime::spawn(future);
        async move { handle.await.expect("compio task failed") }
    }

    fn stream(stream: TcpStream) -> Self::Stream {
        stream.set_nonblocking(false).unwrap();
        compio::net::TcpStream::from_std(stream).expect("attach compio TCP stream")
    }
}

pub struct Tokio {
    runtime: tokio::runtime::Runtime,
    local: tokio::task::LocalSet,
}

impl Tokio {
    pub fn new(profile: Profile) -> Self {
        let mut builder = tokio::runtime::Builder::new_current_thread();
        builder.enable_io();
        if profile == Profile::Matched {
            builder.event_interval(EVENT_INTERVAL as u32);
        }
        eprintln!(
            "Tokio: current_thread + LocalSet, epoll, profile={}",
            profile.name()
        );
        Self {
            runtime: builder.build().expect("build Tokio"),
            local: tokio::task::LocalSet::new(),
        }
    }
}

impl BenchRuntime for Tokio {
    const NAME: &'static str = "tokio";
    type Stream = tokio::net::TcpStream;

    fn block_on<F: Future>(&self, future: F) -> F::Output {
        self.local.block_on(&self.runtime, future)
    }

    fn spawn<F: Future + 'static>(future: F) -> impl Future<Output = F::Output>
    where
        F::Output: 'static,
    {
        let handle = tokio::task::spawn_local(future);
        async move { handle.await.expect("Tokio task failed") }
    }

    fn stream(stream: TcpStream) -> Self::Stream {
        stream.set_nonblocking(true).unwrap();
        tokio::net::TcpStream::from_std(stream).expect("attach Tokio TCP stream")
    }
}
