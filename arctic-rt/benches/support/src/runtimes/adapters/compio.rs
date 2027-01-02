use std::future::Future;
use std::net::TcpStream as StdTcpStream;

use compio::net::TcpStream;
use compio::runtime::{Runtime, spawn};

use crate::{BenchRuntime, Profile};

pub struct Compio(Runtime);

impl Compio {
    pub fn new(profile: Profile) -> Self {
        Self(profile.compio())
    }
}

impl BenchRuntime for Compio {
    const NAME: &'static str = "compio";
    type Stream = TcpStream;

    fn block_on<F: Future>(&self, future: F) -> F::Output {
        self.0.block_on(future)
    }

    fn spawn<F: Future + 'static>(future: F) -> impl Future<Output = F::Output>
    where
        F::Output: 'static,
    {
        let handle = spawn(future);
        async move { handle.await.expect("compio task failed") }
    }

    fn stream(stream: StdTcpStream) -> Self::Stream {
        stream.set_nonblocking(false).unwrap();
        TcpStream::from_std(stream).expect("attach compio TCP stream")
    }
}
