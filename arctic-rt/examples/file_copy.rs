//! Copy a file with explicit offsets and reusable owned buffers.

use std::io;

use arctic_rt::buffer::SliceTrait;
use arctic_rt::io::File;
use arctic_rt::io::traits::Device;
use arctic_rt::io_uring::types::FsyncFlags;
use arctic_rt::op::Op;
use arctic_rt::{Error, Result};

fn main() -> std::result::Result<(), Box<dyn std::error::Error>> {
    let mut args = std::env::args().skip(1);
    let source = args
        .next()
        .ok_or("usage: file_copy <source> <new-destination>")?;
    let destination = args
        .next()
        .ok_or("usage: file_copy <source> <new-destination>")?;
    if args.next().is_some() {
        return Err("usage: file_copy <source> <new-destination>".into());
    }

    let copied = arctic_rt::block_on(copy(&source, &destination))
        .map_err(|error| error.into_error())?
        .map_err(|error| error.into_error())?;
    println!("Copied {copied} bytes");
    Ok(())
}

async fn copy(source: &str, destination: &str) -> Result<u64> {
    let source = File::open(source, libc::O_RDONLY | libc::O_CLOEXEC, 0).await?;
    // Refuse to overwrite an existing destination, including the source itself.
    let destination = File::open(
        destination,
        libc::O_WRONLY | libc::O_CREAT | libc::O_EXCL | libc::O_CLOEXEC,
        0o644,
    )
    .await?;

    let mut buffer = vec![0; 64 * 1024];
    let mut offset = 0;
    loop {
        let (result, returned) = Op::read(source.fd(), buffer, offset).await?;
        let read = result?;
        if read == 0 {
            break;
        }

        let mut remaining = returned.slice(..read)?;
        let mut write_offset = offset;
        while !remaining.is_empty() {
            let (result, returned) = Op::write(destination.fd(), remaining, write_offset).await?;
            let written = result?;
            if written == 0 {
                return Err(Error::from(io::Error::new(
                    io::ErrorKind::WriteZero,
                    "file write returned zero",
                ))
                .into());
            }
            write_offset += written as u64;
            remaining = returned.slice(written..)?;
        }
        buffer = remaining.into_inner();
        offset += read as u64;
    }

    Op::fsync(destination.fd(), FsyncFlags::empty()).await??;
    Ok(offset)
}
