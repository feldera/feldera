//! `fda logs` without `--watch` prints the retained logs and exits, even for a
//! pipeline that never stops logging.
#![deny(clippy::disallowed_methods)]

use std::io::{BufRead, BufReader, Write};
use std::net::{TcpListener, TcpStream};
use std::process::{Command, Stdio};
use std::thread;

use feldera_test::wait;

/// Answers `/logs?follow=false` with two lines, and any other `/logs` request with a third line, as
/// a pipeline that goes on logging does.
fn serve_logs(stream: TcpStream) {
    let mut reader = BufReader::new(stream.try_clone().expect("clone stream"));
    let mut request_line = String::new();
    reader.read_line(&mut request_line).expect("read request");
    // Skip the headers; a GET has no body.
    let mut header = String::new();
    while reader.read_line(&mut header).expect("read header") > 2 {
        header.clear();
    }

    let mut stream = stream;
    let target = request_line.split(' ').nth(1).unwrap_or_default();
    if !target.starts_with("/v0/pipelines/p/logs") {
        let _ = stream.write_all(b"HTTP/1.1 404 Not Found\r\ncontent-length: 0\r\n\r\n");
        return;
    }
    let lines = if target.contains("follow=false") {
        "one\ntwo\n"
    } else {
        "one\ntwo\nmore\n"
    };
    // One write: `fda` gives up on a server that pauses between two lines.
    let response = format!(
        "HTTP/1.1 200 OK\r\ncontent-type: text/plain\r\ntransfer-encoding: chunked\r\n\r\n\
         {:x}\r\n{lines}\r\n0\r\n\r\n",
        lines.len()
    );
    let _ = stream.write_all(response.as_bytes());
}

#[test]
fn logs_without_watch_exits_on_a_busy_pipeline() {
    let listener = TcpListener::bind("127.0.0.1:0").expect("bind");
    let host = format!("http://{}", listener.local_addr().expect("local address"));
    thread::spawn(move || {
        for stream in listener.incoming().flatten() {
            thread::spawn(move || serve_logs(stream));
        }
    });

    let mut fda = Command::new(env!("CARGO_BIN_EXE_fda"))
        .env_remove("FELDERA_API_KEY")
        .env_remove("FELDERA_OIDC_TOKEN_FILE")
        .env_remove("FELDERA_AUTH_TOKEN_COMMAND")
        .args(["--host", &host, "--retries", "0", "logs", "p"])
        .stdout(Stdio::piped())
        .spawn()
        .expect("run fda");
    if let Err(timeout) = wait("fda to exit", || fda.try_wait().unwrap().is_some()) {
        fda.kill().unwrap();
        panic!("{timeout}");
    }
    let output = fda.wait_with_output().unwrap();
    assert_eq!(String::from_utf8_lossy(&output.stdout), "one\ntwo\n");
}
