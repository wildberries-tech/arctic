use io_uring::{IoUring, Parameters, register::Probe, types::IOU_PBUF_RING_INC};
use std::{io, sync::OnceLock};

#[derive(Debug)]
struct UringCaps {
    _params: Parameters,
    _probe: Probe,
    additional_caps: AdditionalCaps,
}

#[derive(Debug)]
struct AdditionalCaps {
    supports_pbuf_ring_inc: bool,
}

static URING_CAPS: OnceLock<io::Result<UringCaps>> = OnceLock::new();

fn uring_caps() -> io::Result<&'static UringCaps> {
    match URING_CAPS.get_or_init(init_uring_caps) {
        Ok(caps) => Ok(caps),
        Err(e) => Err(io::Error::new(e.kind(), e.to_string())),
    }
}

fn init_uring_caps() -> io::Result<UringCaps> {
    let ring = IoUring::new(8)?;

    let params = ring.params().clone();

    let mut probe = Probe::new();
    ring.submitter().register_probe(&mut probe)?;

    let additional_caps = AdditionalCaps {
        supports_pbuf_ring_inc: check_pbuf_ring_inc_support(&ring),
    };

    Ok(UringCaps {
        _params: params,
        _probe: probe,
        additional_caps,
    })
}

fn check_pbuf_ring_inc_support(ring: &IoUring) -> bool {
    let flags = IOU_PBUF_RING_INC;
    match unsafe {
        ring.submitter()
            .register_buf_ring_with_flags(0, 2, 999, flags as u16)
    } {
        // Interpret EINVAL as lack of support for the incremental-registration flag.
        // Other outcomes, including errors from the null probe address, count as support.
        Err(err) if let Some(libc::EINVAL) = err.raw_os_error() => false,
        _ => true,
    }
}

pub(crate) fn supports_incremental_provided_buffers() -> bool {
    uring_caps()
        .map(|c| c.additional_caps.supports_pbuf_ring_inc)
        .unwrap_or(false)
}
