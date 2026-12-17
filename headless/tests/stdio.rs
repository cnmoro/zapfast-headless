//! Drive the actual CLI with a clean profile, with no external account or network.
use serde_json::{Value, json};
use std::{
    io::{BufRead, BufReader, Write},
    process::{Command, Stdio},
};

const PROGRAM: &str = env!("CARGO_BIN_EXE_zapfast-headless");

fn mcp(allow: bool) {
    let tmp = tempfile::tempdir().unwrap();
    let dir = tmp.path().join("profile");
    let listener = std::net::TcpListener::bind("127.0.0.1:0").unwrap();
    let port = listener.local_addr().unwrap().port().to_string();
    let run = || {
        let mut command = Command::new(PROGRAM);
        command
            .env("ZAPFAST_DIR", &dir)
            .env_remove("ZAPFAST_TOKEN")
            .env("ZAPFAST_PORT", &port);
        command
    };
    assert!(run().arg("init").status().unwrap().success());
    let token = std::fs::read_to_string(dir.join("token")).unwrap();
    let api = std::thread::spawn(move || {
        let (mut stream, _) = listener.accept().unwrap();
        let mut headers = BufReader::new(&stream).lines().map(Result::unwrap);
        assert_eq!(headers.next().unwrap(), "GET /v1/status HTTP/1.1");
        assert!(
            headers
                .take_while(|h| !h.is_empty())
                .any(|h| h == format!("authorization: Bearer {}", token.trim()))
        );
        let body = r#"{"state":"connected"}"#;
        write!(stream,"HTTP/1.1 200 OK\r\nContent-Type: application/json\r\nContent-Length: {}\r\nConnection: close\r\n\r\n{body}",body.len()).unwrap();
    });
    let mut command = run();
    command.arg("mcp");
    if allow {
        command.arg("--allow-send");
    }
    let mut child = command
        .stdin(Stdio::piped())
        .stdout(Stdio::piped())
        .spawn()
        .unwrap();
    let mut stdin = child.stdin.take().unwrap();
    let mut lines = BufReader::new(child.stdout.take().unwrap()).lines();
    let mut next = || serde_json::from_str::<Value>(&lines.next().unwrap().unwrap()).unwrap();
    writeln!(stdin,"{}",json!({"jsonrpc":"2.0","id":1,"method":"initialize","params":{
        "protocolVersion":"2025-06-18","capabilities":{},"clientInfo":{"name":"fixture","version":"1"}}})).unwrap();
    assert!(next()["result"]["capabilities"]["tools"].is_object());
    writeln!(
        stdin,
        "{}",
        json!({"jsonrpc":"2.0","method":"notifications/initialized"})
    )
    .unwrap();
    writeln!(
        stdin,
        "{}",
        json!({"jsonrpc":"2.0","id":2,"method":"tools/list"})
    )
    .unwrap();
    let tools = next();
    writeln!(stdin,"{}",json!({"jsonrpc":"2.0","id":10,"method":"tools/call","params":{"name":"get_status","arguments":{}}})).unwrap();
    assert_eq!(next()["result"]["structuredContent"]["state"], "connected");
    api.join().unwrap();
    let names: Vec<_> = tools["result"]["tools"]
        .as_array()
        .unwrap()
        .iter()
        .map(|tool| tool["name"].as_str().unwrap())
        .collect();
    assert!(names.contains(&"get_status"));
    assert!(names.contains(&"list_messages"));
    assert!(names.contains(&"list_chats"));
    assert_eq!(names.contains(&"send_text"), allow);
    writeln!(
        stdin,
        "{}",
        json!({"jsonrpc":"2.0","id":3,"method":"tools/call","params":{"name":"send_text",
        "arguments":{"chat":"123456789","text":"fixture","request_id":"once"}}})
    )
    .unwrap();
    let response = next();
    if allow {
        assert_eq!(response["result"]["isError"], true);
    } else {
        assert!(response.get("error").is_some(), "{response}");
    }
    drop(stdin);
    assert!(child.wait().unwrap().success());
}

#[test]
fn read_only_by_default() {
    mcp(false)
}

#[test]
fn allow_send_opt_in() {
    mcp(true)
}
