use std::future::Future;
use std::net::TcpStream;
use std::os::fd::OwnedFd;

use arctic_rt::Runtime;

use crate::{BenchRuntime, Profile};

pub struct Arctic(Runtime);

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
        OwnedFd::from(stream).into()
    }
}
