//! TCP echo server. Run `tcp` in another terminal to connect to it.

use std::io;
use std::net::SocketAddr;

use arctic_rt::buffer::SliceTrait;
use arctic_rt::io::traits::Device;
use arctic_rt::io::{SharedFd, TcpListener, TcpStream};
use arctic_rt::op::Op;
use arctic_rt::{Error, Result};

fn main() -> std::result::Result<(), Box<dyn std::error::Error>> {
    let mut args = std::env::args().skip(1);
    let address = args
        .next()
        .unwrap_or_else(|| "127.0.0.1:8080".into())
        .parse()?;
    if args.next().is_some() {
        return Err("usage: server [address:port]".into());
    }

    arctic_rt::block_on(serve(address))
        .map_err(|error| error.into_error())?
        .map_err(|error| error.into_error())?;
    Ok(())
}

async fn serve(address: SocketAddr) -> Result<()> {
    let listener = TcpListener::bind(address, 128).await?;
    println!("TCP echo server listening on {}", listener.local_addr()?);

    loop {
        let (stream, peer) = listener.accept().await?;
        // Ordinary handles detach on drop, so each connection runs independently.
        drop(arctic_rt::spawn(async move {
            if let Err(error) = echo(stream).await {
                eprintln!("connection {peer}: {error:?}");
            }
        })?);
    }
}

async fn echo(stream: TcpStream) -> Result<()> {
    let mut buffer = vec![0; 16 * 1024];
    loop {
        let (result, returned) = Op::recv(stream.fd(), buffer, 0).await?;
        let received = result?;
        if received == 0 {
            return Ok(());
        }

        // Only the initialized payload is sent, then the allocation is reused.
        buffer = send_all(stream.fd(), returned, received).await?;
    }
}

async fn send_all(fd: &SharedFd, buffer: Vec<u8>, len: usize) -> Result<Vec<u8>> {
    let mut remaining = buffer.slice(..len)?;
    while !remaining.is_empty() {
        let (result, returned) = Op::send(fd, remaining, libc::MSG_NOSIGNAL).await?;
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
    Ok(remaining.into_inner())
}
