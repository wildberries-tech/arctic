//! Runtime settings shared by benchmark binaries, each using a subset of the drivers.

#![allow(dead_code)]

use compio::driver::{DriverType, ProactorBuilder};

pub const SQ_ENTRIES: u32 = 1024;
// Glommio cannot set CQSIZE. Leave it unset everywhere to keep setup flags at zero.
pub const EXPECTED_CQ_ENTRIES: u32 = 2 * SQ_ENTRIES;
pub const EVENT_INTERVAL: usize = 61;

#[derive(Clone, Copy, PartialEq)]
pub enum Profile {
    Defaults,
    Matched,
}

impl Profile {
    pub fn from_env() -> Self {
        match std::env::var("RUNTIME_BENCH_PROFILE").as_deref() {
            Ok("defaults") => Self::Defaults,
            Ok("matched") | Err(std::env::VarError::NotPresent) => Self::Matched,
            other => panic!("invalid RUNTIME_BENCH_PROFILE: {other:?}; use defaults or matched"),
        }
    }

    pub fn name(self) -> &'static str {
        match self {
            Self::Defaults => "defaults",
            Self::Matched => "matched",
        }
    }

    pub fn describe(self) {
        match self {
            Self::Defaults => {
                eprintln!("profile=defaults: runtime-specific ring and scheduler settings")
            }
            Self::Matched => eprintln!(
                "profile=matched: main io_uring target SQ={SQ_ENTRIES}, CQ=auto (expected {EXPECTED_CQ_ENTRIES}), setup flags=0; Arctic wake_batch_size / Tokio and Compio event_interval={EVENT_INTERVAL}"
            ),
        }
    }

    pub fn arctic(self) -> arctic_rt::Builder {
        let builder = arctic_rt::Builder::new();

        if self == Self::Defaults {
            return builder;
        }

        builder
            .wake_batch_size(EVENT_INTERVAL)
            .io_uring(arctic_rt::IoUringOptions {
                buffer_entries: SQ_ENTRIES.try_into().unwrap(),
                cqsize: None,
                sqpoll: None,
                submit_all: false,
                coop_taskrun: false,
                taskrun_flag: false,
                defer_taskrun: false,
                single_issuer: false,
            })
    }

    pub fn compio(self) -> compio::runtime::Runtime {
        let mut builder = compio::runtime::RuntimeBuilder::new();
        let mut driver = ProactorBuilder::new();
        driver.driver_type(DriverType::IoUring);

        if self == Self::Matched {
            // Compio's CQSIZE and SQPOLL setters only enable these options.
            driver
                .capacity(SQ_ENTRIES)
                .single_issuer(false)
                .coop_taskrun(false)
                .taskrun_flag(false)
                .defer_taskrun(false);

            builder.event_interval(EVENT_INTERVAL);
        }

        let rt = builder.with_proactor(driver).build().expect("build Compio");

        assert_eq!(
            rt.driver_type(),
            DriverType::IoUring,
            "Compio must not fall back to polling"
        );

        rt
    }

    pub fn tokio(self) -> tokio::runtime::Builder {
        let mut builder = tokio::runtime::Builder::new_current_thread();

        if self == Self::Matched {
            builder.event_interval(EVENT_INTERVAL as u32);
        }

        builder
    }

    pub fn tokio_uring(self) -> tokio_uring::Builder {
        let mut builder = tokio_uring::builder();

        if self == Self::Matched {
            builder
                .entries(SQ_ENTRIES)
                .uring_builder(&tokio_uring::uring_builder());
        }

        builder
    }

    pub fn glommio(self) -> glommio::LocalExecutorBuilder {
        let builder = glommio::LocalExecutorBuilder::default();

        match self {
            Self::Defaults => builder,
            Self::Matched => builder.ring_depth(SQ_ENTRIES as usize),
        }
    }

    pub fn monoio(self) -> monoio::RuntimeBuilder<monoio::IoUringDriver> {
        let builder = monoio::RuntimeBuilder::new();

        match self {
            Self::Defaults => builder,

            // Both drivers use io-uring 0.6. This factory returns a plain
            // io_uring::Builder, not a Tokio runtime or driver.
            Self::Matched => builder
                .with_entries(SQ_ENTRIES)
                .uring_builder(tokio_uring::uring_builder()),
        }
    }
}
