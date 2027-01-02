#[cfg(feature = "arctic-rt")]
mod arctic_rt;
#[cfg(feature = "compio")]
mod compio;
#[cfg(feature = "glommio")]
mod glommio;
#[cfg(feature = "monoio")]
mod monoio;
#[cfg(feature = "smol")]
mod smol;
#[cfg(feature = "tokio")]
mod tokio;
#[cfg(feature = "tokio-uring")]
mod tokio_uring;

#[cfg(any(
    feature = "arctic-rt",
    feature = "compio",
    feature = "glommio",
    feature = "monoio",
    feature = "smol",
    feature = "tokio",
    feature = "tokio-uring"
))]
mod control;
#[cfg(any(
    feature = "arctic-rt",
    feature = "compio",
    feature = "glommio",
    feature = "monoio",
    feature = "smol",
    feature = "tokio",
    feature = "tokio-uring"
))]
mod echo;
#[cfg(any(
    feature = "arctic-rt",
    feature = "compio",
    feature = "glommio",
    feature = "monoio",
    feature = "smol",
    feature = "tokio",
    feature = "tokio-uring"
))]
mod flow;
#[cfg(any(
    feature = "arctic-rt",
    feature = "compio",
    feature = "glommio",
    feature = "monoio",
    feature = "smol",
    feature = "tokio",
    feature = "tokio-uring"
))]
mod udp;

use std::io::{self, Write};

use anyhow::{Result, bail, ensure};
use common::probe::{self, Request};
use common::proto::{Event, TcpServer, UdpFlow, UdpFlowServer, UdpServer, WorkerReport};
use serde::de::DeserializeOwned;

#[cfg(feature = "arctic-rt")]
pub use self::arctic_rt::{multishot, tcp_buffer, tcp_send};

pub trait Server {
    fn tcp_echo(params: TcpServer) -> Result<WorkerReport>;
    fn udp_echo(params: UdpServer) -> Result<WorkerReport>;
    fn udp_flow(flow: UdpFlow) -> Result<WorkerReport>;
}

macro_rules! dispatch {
    ($runtime:expr, $method:ident, $params:expr) => {
        match $runtime {
            #[cfg(feature = "arctic-rt")]
            common::proto::Runtime::Arctic => arctic_rt::Server::$method($params),
            #[cfg(feature = "compio")]
            common::proto::Runtime::Compio => compio::Server::$method($params),
            #[cfg(feature = "glommio")]
            common::proto::Runtime::Glommio => glommio::Server::$method($params),
            #[cfg(feature = "monoio")]
            common::proto::Runtime::Monoio => monoio::Server::$method($params),
            #[cfg(feature = "smol")]
            common::proto::Runtime::Smol => smol::Server::$method($params),
            #[cfg(feature = "tokio")]
            common::proto::Runtime::Tokio => tokio::Server::$method($params),
            #[cfg(feature = "tokio-uring")]
            common::proto::Runtime::TokioUring => tokio_uring::Server::$method($params),
            #[allow(unreachable_patterns)]
            runtime => bail!("server was built without support for {runtime:?}"),
        }
    };
}

pub fn tcp_echo(params: TcpServer) -> Result<WorkerReport> {
    ensure!(params.buffer_bytes > 0, "empty TCP buffer");

    if let Some(spec) = params.half_close {
        ensure!(
            spec.request_bytes > 0 && spec.response_bytes > 0,
            "empty half-close payload"
        );
    }

    dispatch!(params.runtime, tcp_echo, params)
}

pub fn udp_echo(params: UdpServer) -> Result<WorkerReport> {
    ensure!(
        (8..=65507).contains(&params.payload_bytes),
        "invalid UDP payload size"
    );

    dispatch!(params.runtime, udp_echo, params)
}

pub fn udp_flow(params: UdpFlowServer) -> Result<WorkerReport> {
    common::udp::validate(params.flow)?;
    dispatch!(params.runtime, udp_flow, params.flow)
}

pub fn run<T: DeserializeOwned>(execute: impl FnOnce(T) -> Result<WorkerReport>) -> Result<()> {
    let result = Request::read().and_then(|request| match request {
        Request::Run(params) => execute(params),
        Request::Probe(params) => probe::collect(params),
    });

    match result {
        Ok(report) => emit(Event::Finished(report)),
        Err(error) => {
            emit(Event::Failed(format!("{error:#}")))?;
            Err(error)
        }
    }
}

/// Each event occupies one line on the worker's stdout.
fn emit(event: Event) -> Result<()> {
    let mut output = io::stdout().lock();
    serde_json::to_writer(&mut output, &event)?;
    writeln!(output)?;
    Ok(output.flush()?)
}
