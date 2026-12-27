use std::future::Future;
use std::net::TcpStream;

use super::{Profile, tcp::BenchStream};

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
        Self(profile.arctic().build().expect("build Arctic io_uring"))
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
        Self(profile.compio())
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
        let mut builder = profile.tokio();
        builder.enable_io();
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
