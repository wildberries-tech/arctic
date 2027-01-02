use std::{env, path::PathBuf};

fn main() {
    let manifest_dir =
        PathBuf::from(env::var_os("CARGO_MANIFEST_DIR").expect("CARGO_MANIFEST_DIR"));

    println!("cargo:rerun-if-changed={}", manifest_dir.display());

    if !manifest_dir.is_dir() {
        return;
    }

    let lock = manifest_dir
        .ancestors()
        .map(|directory| directory.join("Cargo.lock"))
        .find(|candidate| candidate.is_file())
        .unwrap_or_else(|| {
            panic!(
                "could not find Cargo.lock above its injected proxy at {}",
                manifest_dir.display()
            )
        });

    println!("cargo:rerun-if-changed={}", lock.display());
    println!("cargo:rustc-env=CARGO_LOCK_PATH={}", lock.display());
}
