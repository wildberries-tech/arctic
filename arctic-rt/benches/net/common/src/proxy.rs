use std::time::Duration;

use anyhow::{Result, ensure};
use tokio::io::{AsyncReadExt, AsyncWriteExt};
use tokio::net::TcpStream;
use tokio::time::sleep;

use crate::proto::{ProxyProfile, Traffic};
use crate::tcp::payload_bytes;
use crate::timed;

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Peer {
    Client,
    Upstream,
}

pub async fn exchange(
    traffic: Traffic,
    stream: &mut TcpStream,
    peer: Peer,
    is_warmup: bool,
) -> Result<()> {
    let has_upload = traffic.profile != ProxyProfile::SlowClient;
    let has_download = traffic.profile != ProxyProfile::SlowUpstream;

    let (has_send, has_receive, tag) = match peer {
        Peer::Client => (has_upload, has_download, 0x55_u8),
        Peer::Upstream => (has_download, has_upload, 0xaa_u8),
    };

    let (mut reader, mut writer) = stream.split();
    let size = payload_bytes(traffic.profile);

    let send = async {
        if has_send {
            let mut data = vec![tag; size];

            for seq in 0..traffic.chunks {
                data[..4].copy_from_slice(&seq.to_be_bytes());
                timed(writer.write_all(&data)).await?;
            }
        }

        if !is_warmup && peer == Peer::Client {
            timed(writer.shutdown()).await?;
        }

        Ok(())
    };

    let receive = async {
        if has_receive {
            let mut expected = vec![!tag; size];
            let mut data = vec![0; size];

            for seq in 0..traffic.chunks {
                if traffic.profile != ProxyProfile::FullDuplex {
                    sleep(Duration::from_micros(traffic.slow_read_us)).await;
                }

                expected[..4].copy_from_slice(&seq.to_be_bytes());
                timed(reader.read_exact(&mut data)).await?;
                ensure!(data == expected, "invalid stream chunk {seq}");
            }
        }

        Ok::<_, anyhow::Error>(())
    };

    tokio::try_join!(send, receive)?;
    Ok(())
}
