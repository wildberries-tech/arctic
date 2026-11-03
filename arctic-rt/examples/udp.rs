//! Exchange a datagram between two connected local UDP sockets.

use arctic_rt::Result;
use arctic_rt::buffer::SliceTrait;
use arctic_rt::io::UdpSocket;

fn main() -> Result<()> {
    arctic_rt::block_on(async {
        let server = UdpSocket::bind(([127, 0, 0, 1], 0).into()).await?;
        let client = UdpSocket::bind(([127, 0, 0, 1], 0).into()).await?;
        client.connect(server.local_addr()?).await?;
        server.connect(client.local_addr()?).await?;

        let (result, _) = client.send(b"hello over UDP".to_vec()).await?;
        println!("Sent {} bytes", result?);

        let (result, buffer) = server.recv(vec![0; 1024]).await?;
        let received = result?;
        // A zero-length UDP datagram is a message, not an end-of-stream marker.
        let (result, _) = server.send(buffer.slice(..received)?).await?;
        result?;

        let (result, buffer) = client.recv(vec![0; 1024]).await?;
        let received = result?;
        println!("Echo: {}", String::from_utf8_lossy(&buffer[..received]));
        Ok(())
    })?
}
