mod metrics;
#[path = "../support/profile.rs"]
mod profile;
mod workloads;

use std::future::Future;
use std::process::Command;

use profile::Profile;
use workloads::run;

const RUNTIMES: &str = "arctic,tokio,tokio-uring,compio,glommio,monoio,smol";

fn main() {
    if let Ok(name) = std::env::var("ARCTIC_TASK_BENCH_CHILD") {
        dispatch(&name);
        return metrics::save(&name);
    }

    Profile::from_env().describe();

    println!(
        "{:<12} {:<15} {:>10} {:>14} {:>12} {:>12} {:>12}",
        "runtime", "scenario", "ns/op", "ops/sec", "allocs/op", "bytes/op", "peak Δ B"
    );

    let names = std::env::var("RUNTIME_BENCH_RUNTIMES").unwrap_or_else(|_| RUNTIMES.into());
    let mut failed = false;

    // Run benchmarks in isolated processes.
    for name in names.split(',').map(str::trim) {
        let status = Command::new(std::env::current_exe().unwrap())
            .env("ARCTIC_TASK_BENCH_CHILD", name)
            .status()
            .expect("execute test");

        if !status.success() {
            eprintln!("{name} failed: {status}");
            failed = true;
        }
    }

    if failed {
        std::process::exit(1);
    }
}

trait Spawn {
    fn spawn(&self, f: impl Future<Output = ()> + 'static) -> impl Future<Output = ()> + 'static;
}

macro_rules! executor {
    ($name:ident, $spawn:expr, $join:expr) => {
        struct $name;
        impl Spawn for $name {
            fn spawn(
                &self,
                f: impl Future<Output = ()> + 'static,
            ) -> impl Future<Output = ()> + 'static {
                let task = ($spawn)(f);
                async move { ($join)(task.await) }
            }
        }
    };
}

executor!(Arctic, |f| arctic_rt::spawn(f).unwrap(), Result::unwrap);
executor!(Tokio, tokio::task::spawn_local, Result::unwrap);
executor!(TokioUring, tokio_uring::spawn, Result::unwrap);
executor!(Compio, compio::runtime::spawn, Result::unwrap);
executor!(Glommio, glommio::spawn_local, std::convert::identity);
executor!(Monoio, monoio::spawn, std::convert::identity);

impl Spawn for smol::LocalExecutor<'static> {
    fn spawn(&self, f: impl Future<Output = ()> + 'static) -> impl Future<Output = ()> + 'static {
        self.spawn(f)
    }
}

fn dispatch(name: &str) {
    let profile = Profile::from_env();

    match name {
        "arctic" => profile
            .arctic()
            .build()
            .expect("arctic runtime")
            .block_on(run(name, &Arctic))
            .expect("run arctic benches"),
        "tokio" => {
            let rt = profile.tokio().build().expect("build tokio runtime");
            tokio::task::LocalSet::new().block_on(&rt, run(name, &Tokio));
        }
        "tokio-uring" => profile.tokio_uring().start(run(name, &TokioUring)),
        "compio" => profile.compio().block_on(run(name, &Compio)),
        "glommio" => profile
            .glommio()
            .make()
            .expect("build glommio runtime")
            .run(run(name, &Glommio)),
        "monoio" => profile
            .monoio()
            .build()
            .expect("build monoio runtime")
            .block_on(run(name, &Monoio)),
        "smol" => {
            let ex = smol::LocalExecutor::new();
            smol::block_on(ex.run(run(name, &ex)));
        }
        _ => panic!("unknown runtime {name:?}; expected one of {RUNTIMES}"),
    }
}
