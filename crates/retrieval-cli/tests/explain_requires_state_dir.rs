//! `--explain` is a CLI-only view over a persisted candidate window. Without
//! `--state-dir` there is no window to explain, so the command must fail as a
//! usage error instead of printing a notice and running the query anyway.

use std::process::Command;

#[test]
fn explain_without_state_dir_exits_nonzero_with_usage_error() {
    let repository = std::env::temp_dir().join(format!(
        "retrieval-cli-explain-{}-{}",
        std::process::id(),
        std::time::SystemTime::now()
            .duration_since(std::time::UNIX_EPOCH)
            .expect("clock")
            .as_nanos()
    ));
    std::fs::create_dir_all(&repository).expect("repository directory");
    let output = Command::new(env!("CARGO_BIN_EXE_symbolgraph"))
        .args(["query", "find", "--query", "Widget", "--explain", "--repo"])
        .arg(&repository)
        .output()
        .expect("run retrieval");
    let _ = std::fs::remove_dir_all(&repository);
    assert!(!output.status.success(), "{output:?}");
    assert!(output.stdout.is_empty(), "{output:?}");
    assert!(
        String::from_utf8_lossy(&output.stderr).contains("explain requires --state-dir"),
        "{output:?}"
    );
}
