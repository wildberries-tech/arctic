use std::future::Future;
use std::net::TcpStream as StdTcpStream;

use tokio::net::TcpStream;
use tokio::runtime::Runtime;
use tokio::task::{LocalSet, spawn_local};

use crate::{BenchRuntime, Profile};

pub struct Tokio {
    runtime: Runtime,
    local: LocalSet,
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
            local: LocalSet::new(),
        }
    }
}

impl BenchRuntime for Tokio {
    const NAME: &'static str = "tokio";
    type Stream = TcpStream;

    fn block_on<F: Future>(&self, future: F) -> F::Output {
        self.local.block_on(&self.runtime, future)
    }

    fn spawn<F: Future + 'static>(future: F) -> impl Future<Output = F::Output>
    where
        F::Output: 'static,
    {
        let handle = spawn_local(future);
        async move { handle.await.expect("Tokio task failed") }
    }

    fn stream(stream: StdTcpStream) -> Self::Stream {
        stream.set_nonblocking(true).unwrap();
        TcpStream::from_std(stream).expect("attach Tokio TCP stream")
    }
}
