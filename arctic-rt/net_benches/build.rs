use std::env;
use std::error::Error;
use std::process::Command;

fn main() -> Result<(), Box<dyn Error>> {
    println!("cargo::rerun-if-changed=build.rs");
    println!("cargo::rerun-if-env-changed=RUSTC");

    let compiler = Command::new(env::var_os("RUSTC").ok_or("missing RUSTC")?)
        .arg("-vV")
        .output()?;

    if !compiler.status.success() {
        return Err("could not identify the worker compiler".into());
    }

    let version = String::from_utf8(compiler.stdout)?;
    let version = version.lines().collect::<Vec<_>>().join(" · ");
    println!("cargo::rustc-env=BENCH_RUSTC={version}");

    for key in [
        "TARGET",
        "PROFILE",
        "OPT_LEVEL",
        "DEBUG",
        "CARGO_CFG_TARGET_FEATURE",
    ] {
        println!("cargo::rustc-env=BENCH_{key}={}", env::var(key)?);
    }

    Ok(())
}
