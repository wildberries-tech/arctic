#[cfg(feature = "criterion")]
mod adapters;

#[cfg(feature = "criterion")]
use std::future::Future;
#[cfg(feature = "criterion")]
use std::net::TcpStream;

#[cfg(feature = "compio")]
pub use compio;
#[cfg(feature = "glommio")]
pub use glommio;
#[cfg(feature = "monoio")]
pub use monoio;
#[cfg(feature = "smol")]
pub use smol;
#[cfg(feature = "tokio")]
pub use tokio;
#[cfg(feature = "tokio-uring")]
pub use tokio_uring;

#[cfg(feature = "criterion")]
pub use self::adapters::arctic_rt::Arctic;
#[cfg(all(feature = "criterion", feature = "compio"))]
pub use self::adapters::compio::Compio;
#[cfg(all(feature = "criterion", feature = "tokio"))]
pub use self::adapters::tokio::Tokio;

#[cfg(feature = "criterion")]
pub trait BenchRuntime: Sized {
    const NAME: &'static str;
    type Stream: super::tcp::BenchStream;

    fn block_on<F: Future>(&self, future: F) -> F::Output;

    fn spawn<F: Future + 'static>(future: F) -> impl Future<Output = F::Output>
    where
        F::Output: 'static;

    fn stream(stream: TcpStream) -> Self::Stream;
}
