//! The TCP source: equivalence with file input, bad lines, connection limits, stop.
// Test code: helpers outside #[test] functions may panic on failure too.
#![allow(clippy::expect_used, clippy::unwrap_used)]

mod common;

use std::io::{Read, Write};
use std::net::{SocketAddr, TcpStream};
use std::path::Path;
use std::sync::mpsc;
use std::thread::{self, JoinHandle};
use std::time::{Duration, Instant};

use common::*;
use weir_telemetry::config::Config;
use weir_telemetry::generator::Profile;
use weir_telemetry::pipeline::{Input, Mode, RunError, RunOptions, RunOutcome, run};
use weir_telemetry::send::send_file;

struct Server {
    addr: SocketAddr,
    cancel: weir_runtime::CancellationToken,
    handle: JoinHandle<Result<RunOutcome, RunError>>,
}

fn start(cfg: Config, out: &Path, exit_after: Option<u64>) -> Server {
    start_with(cfg, out, exit_after, |_| {})
}

fn start_with(
    cfg: Config,
    out: &Path,
    exit_after: Option<u64>,
    adjust: impl FnOnce(&mut RunOptions),
) -> Server {
    let (tx, rx) = mpsc::channel();
    let input = Input::Tcp {
        listen: Some("127.0.0.1:0".to_string()),
        exit_after_connections: exit_after,
        handle_ctrl_c: false,
        bound: Some(tx),
    };
    let mut options = RunOptions::new(input, out, CLOCK);
    adjust(&mut options);
    let cancel = options.cancel.clone();
    let handle = thread::spawn(move || run(&cfg, options));
    let addr = rx
        .recv_timeout(Duration::from_secs(10))
        .expect("the listener reports its address");
    Server {
        addr,
        cancel,
        handle,
    }
}

fn finish(server: Server) -> RunOutcome {
    server
        .handle
        .join()
        .expect("run thread")
        .expect("run succeeds")
}

#[test]
fn tcp_input_gives_the_same_results_as_file_input() {
    let dir = temp_dir("tcp-equivalence");
    let (input, _) = generate_file(&dir, Profile::Faulty, 9, 4_000);
    run_file(&config(""), &input, &dir.join("file"), Mode::Pipelined);

    let server = start(config(""), &dir.join("tcp"), Some(1));
    send_file(&input, &server.addr.to_string(), None).expect("send");
    let outcome = finish(server);
    assert!(outcome.accounting.invariant_holds);

    for name in [
        "windows.jsonl",
        "alerts.jsonl",
        "device_summary.jsonl",
        "accounting.json",
    ] {
        assert!(
            read(&dir.join("file"), name) == read(&dir.join("tcp"), name),
            "{name}"
        );
    }
    // Records with positions carry `conn` instead of `offset`; otherwise identical.
    for name in ["late.jsonl", "dead_letters.jsonl", "duplicates.jsonl"] {
        let from_file = lines(&dir.join("file"), name);
        let from_tcp = lines(&dir.join("tcp"), name);
        assert_eq!(from_file.len(), from_tcp.len(), "{name}");
        for (mut f, t) in from_file.into_iter().zip(from_tcp) {
            assert_eq!(t["conn"], 1);
            assert!(t.get("offset").is_none());
            let object = f.as_object_mut().expect("object");
            object.remove("offset");
            object.insert("conn".to_string(), serde_json::json!(1));
            assert_eq!(f, t, "{name}");
        }
    }
}

#[test]
fn malformed_and_oversized_lines_become_dead_letters() {
    let dir = temp_dir("tcp-bad-lines");
    let server = start(
        config("[pipeline]\nmax_line_bytes = 256\n"),
        &dir.join("out"),
        Some(1),
    );
    let mut stream = TcpStream::connect(server.addr).expect("connect");
    let valid = r#"{"schema_version":1,"device_id":"d","sensor":"flow","ts_ms":1767225600000,"seq":1,"value":2,"gateway_id":"g"}"#;
    let payload = format!(
        "not json\n{}\n{valid}\r\n{{\"unterminated\"",
        "x".repeat(10_000)
    );
    stream.write_all(payload.as_bytes()).expect("write");
    drop(stream);
    let outcome = finish(server);

    let a = &outcome.accounting;
    assert_eq!((a.lines_in, a.accepted, a.invalid), (4, 1, 3));
    let reasons: Vec<(u64, String)> = lines(&dir.join("out"), "dead_letters.jsonl")
        .iter()
        .map(|r| {
            (
                r["line"].as_u64().unwrap_or(0),
                r["reason"].as_str().unwrap_or("").to_string(),
            )
        })
        .collect();
    assert_eq!(
        reasons,
        vec![
            (1, "malformed_json".to_string()),
            (2, "line_too_long".to_string()),
            (4, "malformed_json".to_string()),
        ]
    );
}

#[test]
fn connections_over_the_limit_are_rejected() {
    let dir = temp_dir("tcp-limit");
    let server = start(
        config("[tcp]\nmax_connections = 1\n"),
        &dir.join("out"),
        Some(1),
    );
    let mut first = TcpStream::connect(server.addr).expect("first connection");
    // Make sure the first connection holds the only permit before the second arrives.
    let valid = r#"{"schema_version":1,"device_id":"d","sensor":"flow","ts_ms":1767225600000,"seq":1,"value":2,"gateway_id":"g"}"#;
    first
        .write_all(format!("{valid}\n").as_bytes())
        .expect("write");
    thread::sleep(Duration::from_millis(200));

    let mut second = TcpStream::connect(server.addr).expect("the OS accepts the TCP handshake");
    second
        .set_read_timeout(Some(Duration::from_secs(10)))
        .expect("timeout");
    let mut buf = [0u8; 1];
    let closed = matches!(second.read(&mut buf), Ok(0) | Err(_));
    assert!(closed, "the server closes a connection over the limit");
    drop(first);

    let outcome = finish(server);
    assert_eq!(outcome.metrics.source.connections_rejected, 1);
    assert_eq!(outcome.metrics.source.connections_accepted, 1);
    assert_eq!(outcome.accounting.accepted, 1);
}

#[test]
fn cancellation_flushes_what_was_already_read() {
    let dir = temp_dir("tcp-cancel");
    let server = start(config(""), &dir.join("out"), None);
    let mut stream = TcpStream::connect(server.addr).expect("connect");
    for seq in 0..50 {
        let line = format!(
            r#"{{"schema_version":1,"device_id":"d","sensor":"flow","ts_ms":{},"seq":{seq},"value":2,"gateway_id":"g"}}"#,
            1_767_225_600_000i64 + seq * 1000
        );
        stream
            .write_all(format!("{line}\n").as_bytes())
            .expect("write");
    }
    stream.flush().expect("flush");
    thread::sleep(Duration::from_millis(300));
    server.cancel.cancel();
    let outcome = finish(server);
    drop(stream);
    assert_eq!(outcome.accounting.accepted, 50);
    assert!(outcome.accounting.invariant_holds);
}

#[test]
fn a_failed_stage_ends_the_run_while_clients_are_quiet() {
    // The sink fails on its first record. The client then stays connected and sends
    // nothing, so only the failure itself can end the run (audit finding F1).
    let dir = temp_dir("tcp-stage-failure");
    let server = start_with(config(""), &dir.join("out"), None, |options| {
        options.sink_fail_after_records = Some(0);
    });
    let mut stream = TcpStream::connect(server.addr).expect("connect");
    // A malformed line becomes a dead letter, which reaches the sink at once.
    stream.write_all(b"not json\n").expect("write");
    stream.flush().expect("flush");

    let deadline = Instant::now() + Duration::from_secs(20);
    while !server.handle.is_finished() {
        if Instant::now() >= deadline {
            server.cancel.cancel();
            panic!("the run kept going after the sink had failed");
        }
        thread::sleep(Duration::from_millis(20));
    }
    let error = server
        .handle
        .join()
        .expect("run thread")
        .expect_err("the run fails");
    drop(stream);
    assert!(
        matches!(&error, RunError::Stage { stage, .. } if stage == "sink"),
        "{error}"
    );
    assert_eq!(error.exit_code(), 1);
    // The caller's token is untouched: only the run's own child token was cancelled.
    assert!(!server.cancel.is_cancelled());
}
