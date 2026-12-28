use std::net::UdpSocket;

use anyhow::Result;
use net_benches::traffic::TIMEOUT;
use net_benches::{UdpFlow, parameters, udp_flow};

fn main() -> Result<()> {
    let flow: UdpFlow = parameters()?;
    let socket = UdpSocket::bind(flow.local)?;
    socket.connect(flow.peer)?;
    socket.set_write_timeout(Some(TIMEOUT))?;

    // The reference endpoint uses blocking socket calls regardless of the server runtime.
    smol::block_on(udp_flow::run(flow, async |mut buf| {
        let n = if flow.is_sender {
            socket.send(&buf)?
        } else {
            socket.recv(&mut buf)?
        };

        Ok((n, buf))
    }))
}
