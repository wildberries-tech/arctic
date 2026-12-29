use anyhow::Result;
use net_benches::loadgen::{runtime, timed};
use net_benches::udp_flow::{Stream, run};
use net_benches::{Runtime, UdpFlow};
use tokio::net::UdpSocket;

fn main() -> Result<()> {
    let (runtime, flow) = runtime::<UdpFlow>()?;

    runtime.block_on(run(
        flow,
        Runtime::Tokio,
        async |flow: UdpFlow, stream: Stream| {
            let socket = timed(UdpSocket::bind(flow.local)).await?;
            timed(socket.connect(flow.peer)).await?;

            let task = stream.run_with_timer(
                async move |mut buf| {
                    let n = if flow.is_sender {
                        timed(socket.send(&buf)).await?
                    } else {
                        socket.recv(&mut buf).await?
                    };

                    Ok((n, buf))
                },
                async |delay| {
                    tokio::time::sleep(delay).await;
                    Ok(())
                },
            );

            drop(tokio::spawn(task));
            Ok(())
        },
    ))
}
