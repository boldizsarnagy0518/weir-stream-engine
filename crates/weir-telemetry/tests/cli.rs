//! The `weir` binary: commands and exit codes.
// Test code: helpers outside #[test] functions may panic on failure too.
#![allow(clippy::expect_used, clippy::unwrap_used)]

mod common;

use std::process::Command;

use common::temp_dir;

fn weir(args: &[&str]) -> (i32, String) {
    let output = Command::new(env!("CARGO_BIN_EXE_weir"))
        .args(args)
        .output()
        .expect("run weir");
    let stderr = String::from_utf8_lossy(&output.stderr).into_owned();
    (output.status.code().unwrap_or(-1), stderr)
}

fn default_config() -> String {
    concat!(env!("CARGO_MANIFEST_DIR"), "/../../config/weir.toml").to_string()
}

#[test]
fn gen_then_run_succeeds() {
    let dir = temp_dir("cli-run");
    let data = dir.join("in.ndjson");
    let data = data.to_str().expect("utf-8 path");
    let (code, _) = weir(&[
        "gen",
        "--profile",
        "faulty",
        "--events",
        "2000",
        "--devices",
        "10",
        "--out",
        data,
    ]);
    assert_eq!(code, 0);
    assert!(dir.join("in.truth.json").exists());
    let out = dir.join("out");
    let (code, stderr) = weir(&[
        "run",
        "--config",
        &default_config(),
        "--input",
        data,
        "--out",
        out.to_str().expect("utf-8 path"),
        "--clock",
        "fixed:1798761600000",
    ]);
    assert_eq!(code, 0, "{stderr}");
    assert!(out.join("accounting.json").exists() && out.join("metrics.json").exists());
}

#[test]
fn configuration_errors_exit_with_2() {
    let dir = temp_dir("cli-config");
    let bad = dir.join("bad.toml");
    std::fs::write(&bad, "[time]\nalowed_lateness_ms = 5\n").expect("write");
    let (code, stderr) = weir(&[
        "check-config",
        "--config",
        bad.to_str().expect("utf-8 path"),
    ]);
    assert_eq!(code, 2);
    assert!(stderr.contains("alowed_lateness_ms"), "{stderr}");
    let (code, _) = weir(&["check-config", "--config", &default_config()]);
    assert_eq!(code, 0);
}

#[test]
fn usage_errors_exit_with_2() {
    assert_eq!(weir(&["run", "--config", "x.toml"]).0, 2, "missing --out");
    assert_eq!(
        weir(&[
            "run", "--config", "x", "--input", "a", "--tcp", "--out", "o"
        ])
        .0,
        2
    );
    assert_eq!(
        weir(&[
            "run",
            "--config",
            "x",
            "--clock",
            "sometimes",
            "--input",
            "a",
            "--out",
            "o"
        ])
        .0,
        2
    );
}

#[test]
fn a_missing_input_file_exits_with_1() {
    let dir = temp_dir("cli-missing");
    let (code, stderr) = weir(&[
        "run",
        "--config",
        &default_config(),
        "--input",
        "does-not-exist.ndjson",
        "--out",
        dir.to_str().expect("utf-8 path"),
    ]);
    assert_eq!(code, 1);
    assert!(stderr.contains("does-not-exist.ndjson"), "{stderr}");
}
