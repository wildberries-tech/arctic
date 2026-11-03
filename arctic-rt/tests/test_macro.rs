use std::process::{Command, ExitCode};

type Outcome = Result<(), &'static str>;

#[arctic_rt::test]
async fn unit_body_runs_in_runtime() {
    arctic_rt::Runtime::with_current(|_| ()).expect("current runtime");
    arctic_rt::yield_now().await;
}

#[arctic_rt::test]
async fn successful_result_is_accepted() -> Result<(), &'static str> {
    arctic_rt::yield_now().await;
    Ok(())
}

#[arctic_rt::test]
async fn successful_alias_is_accepted() -> Outcome {
    Ok(())
}

#[arctic_rt::test]
async fn custom_termination_is_accepted() -> ExitCode {
    ExitCode::SUCCESS
}

#[arctic_rt::test]
#[should_panic(expected = "intentional body panic")]
async fn body_panic_is_preserved() {
    panic!("intentional body panic");
}

#[test]
fn returned_errors_fail_the_test_harness() {
    for (name, message) in [
        ("result_error", "intentional result error"),
        ("alias_error", "intentional alias error"),
        (
            "custom_termination_error",
            "custom_termination_error ... FAILED",
        ),
    ] {
        let output = Command::new(std::env::current_exe().expect("test executable"))
            .args(["--ignored", "--exact", name, "--nocapture"])
            .output()
            .expect("run failing test in a child process");
        let stdout = String::from_utf8_lossy(&output.stdout);
        let stderr = String::from_utf8_lossy(&output.stderr);
        assert!(
            !output.status.success(),
            "{name} unexpectedly passed:\n{stdout}\n{stderr}"
        );
        assert!(
            stdout.contains(message) || stderr.contains(message),
            "{name} failed without the expected diagnostic:\n{stdout}\n{stderr}"
        );
    }
}

// These failures are checked in child processes so the main test suite can pass.
#[arctic_rt::test]
#[ignore = "Executed by returned_errors_fail_the_test_harness"]
async fn result_error() -> Result<(), &'static str> {
    Err("intentional result error")
}

#[arctic_rt::test]
#[ignore = "Executed by returned_errors_fail_the_test_harness"]
async fn alias_error() -> Outcome {
    Err("intentional alias error")
}

#[arctic_rt::test]
#[ignore = "Executed by returned_errors_fail_the_test_harness"]
async fn custom_termination_error() -> ExitCode {
    ExitCode::FAILURE
}
