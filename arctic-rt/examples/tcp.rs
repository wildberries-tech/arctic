//! Send a message to the TCP echo server and print its response.

use std::io::{self, Write};
use std::net::SocketAddr;

use arctic_rt::buffer::SliceTrait;
use arctic_rt::io::TcpStream;
use arctic_rt::io::traits::Device;
use arctic_rt::op::Op;
use arctic_rt::{Error, Result};

fn main() -> std::result::Result<(), Box<dyn std::error::Error>> {
    let mut args = std::env::args().skip(1);
    let address = args
        .next()
        .unwrap_or_else(|| "127.0.0.1:8080".into())
        .parse()?;
    let message = args.next().unwrap_or_else(|| "hello from Arctic\n".into());
    if args.next().is_some() {
        return Err("usage: tcp [address:port] [message]".into());
    }

    let response = arctic_rt::block_on(exchange(address, message.into_bytes()))
        .map_err(|error| error.into_error())?
        .map_err(|error| error.into_error())?;
    io::stdout().write_all(&response)?;
    Ok(())
}

async fn exchange(address: SocketAddr, message: Vec<u8>) -> Result<Vec<u8>> {
    let stream = TcpStream::connect(address).await?;
    let mut remaining = message.slice(..)?;
    while !remaining.is_empty() {
        let (result, returned) = Op::send(stream.fd(), remaining, libc::MSG_NOSIGNAL).await?;
        let sent = result?;
        if sent == 0 {
            return Err(Error::from(io::Error::new(
                io::ErrorKind::WriteZero,
                "TCP send returned zero",
            ))
            .into());
        }
        remaining = returned.slice(sent..)?;
    }

    // The server sees EOF after the message and closes once its echo is sent.
    Op::shutdown(stream.fd(), libc::SHUT_WR).await??;

    let mut response = Vec::new();
    let mut buffer = vec![0; 16 * 1024];
    loop {
        let (result, returned) = Op::recv(stream.fd(), buffer, 0).await?;
        let received = result?;
        if received == 0 {
            return Ok(response);
        }
        response.extend_from_slice(&returned[..received]);
        buffer = returned;
    }
}
