use std::net::UdpSocket;
use std::thread::Builder;

use anyhow::Result;
use net_benches::traffic::TIMEOUT;
use net_benches::{UdpFlow, parameters, udp_flow};

fn main() -> Result<()> {
    let flow: UdpFlow = parameters()?;

    smol::block_on(udp_flow::run(
        flow,
        None,
        async |flow: UdpFlow, stream: udp_flow::Stream| {
            let socket = UdpSocket::bind(flow.local)?;
            socket.connect(flow.peer)?;
            socket.set_write_timeout(Some(TIMEOUT))?;

            // The reference endpoint uses blocking socket calls regardless of the server runtime.
            Builder::new().spawn(move || {
                smol::block_on(stream.run(async move |mut buf| {
                    let n = if flow.is_sender {
                        socket.send(&buf)?
                    } else {
                        socket.recv(&mut buf)?
                    };

                    Ok((n, buf))
                }))
            })?;

            Ok(())
        },
    ))
}
