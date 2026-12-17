//! Drive the actual CLI with a clean profile, with no external account or network.
use serde_json::{Value, json};
use std::{
    io::{BufRead, BufReader, Write},
    process::{Command, Stdio},
};

const PROGRAM: &str = env!("CARGO_BIN_EXE_zapfast-headless");

fn mcp(flag: Option<&str>, allow: bool) {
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
    if let Some(flag) = flag {
        command.arg(flag);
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
    let status = next();
    assert_eq!(status["result"]["structuredContent"]["state"], "connected");
    assert_eq!(status["result"]["structuredContent"]["send_enabled"], allow);
    api.join().unwrap();
    let names: Vec<_> = tools["result"]["tools"]
        .as_array()
        .unwrap()
        .iter()
        .map(|tool| tool["name"].as_str().unwrap())
        .collect();
    assert!(names.contains(&"get_status"));
    assert!(names.contains(&"list_messages"));
    assert!(names.contains(&"get_image"));
    assert!(names.contains(&"list_chats"));
    assert!(names.contains(&"wait_for_messages"));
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
fn send_and_monitor_by_default() {
    mcp(None, true)
}

#[test]
fn read_only_opt_in() {
    mcp(Some("--read-only"), false)
}

#[test]
fn legacy_allow_send_still_works() {
    mcp(Some("--allow-send"), true)
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn incoming_alerts_are_content_free_and_message_waits_are_cancellable() {
    use axum::{Json, Router, extract::Query, routing::get};
    use std::{collections::HashMap, sync::mpsc, time::Duration};
    let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    let port = listener.local_addr().unwrap().port().to_string();
    let app = Router::new().route("/v1/status",get(||async {
        Json(json!({"state":"connected","monitoring":{"enabled":true,"active":true,"cursor":5}}))
    })).route("/v1/images",get(|Query(q):Query<HashMap<String,String>>| async move {
        assert_eq!(q["id"], "example");
        assert_eq!(q["chat"], "1234@g.us");
        ([("content-type", "image/png")], b"png".as_slice())
    })).route("/v1/events",get(|Query(q):Query<HashMap<String,String>>|async move {
        if q["cursor"]=="6" { std::future::pending::<()>().await; }
        assert_eq!(q["cursor"],"5");
        Json(json!({"messages":[{"text":"untrusted text","id":"example"}],"cursor":6,"has_more":false}))
    }));
    let api = tokio::spawn(async move { axum::serve(listener, app).await.unwrap() });
    let mut child = Command::new(PROGRAM)
        .arg("mcp")
        .env("ZAPFAST_PORT", port)
        .env("ZAPFAST_TOKEN", "synthetic-123456789-123456789-123456789")
        .stdin(Stdio::piped())
        .stdout(Stdio::piped())
        .spawn()
        .unwrap();
    let mut stdin = child.stdin.take().unwrap();
    let (tx, rx) = mpsc::channel();
    let output = child.stdout.take().unwrap();
    let reader = std::thread::spawn(move || {
        for line in BufReader::new(output).lines() {
            tx.send(serde_json::from_str::<Value>(&line.unwrap()).unwrap())
                .unwrap();
        }
    });
    let next = || {
        rx.recv_timeout(Duration::from_secs(5))
            .expect("MCP response")
    };
    let mut send = |id: Option<i64>, method: &str, params: Value| {
        let mut msg = json!({"jsonrpc":"2.0","method":method,"params":params});
        if let Some(id) = id {
            msg["id"] = json!(id);
        }
        // Leave a partial request in stdin while the initial notification
        // is delivered, then finish the frame after receiving the alert.
        if method == "notifications/initialized" {
            writeln!(stdin, "{msg}").unwrap();
            write!(stdin, "{{").unwrap();
        } else if id == Some(2) {
            writeln!(stdin, "{}", &msg.to_string()[1..]).unwrap();
        } else {
            writeln!(stdin, "{msg}").unwrap();
        }
    };
    send(
        Some(1),
        "initialize",
        json!({"protocolVersion":"2025-06-18","capabilities":{},"clientInfo":{"name":"claude-code","version":"1"}}),
    );
    let hello = next();
    let caps = &hello["result"]["capabilities"];
    assert!(caps["experimental"]["claude/channel"].is_object());
    assert_eq!(caps["resources"]["subscribe"], true);
    send(None, "notifications/initialized", json!({}));
    let alert = next();
    assert_eq!(alert["method"], "notifications/claude/channel");
    assert_eq!(alert["params"]["meta"]["start_cursor"], "5");
    assert!(!alert.to_string().contains("untrusted text"));
    let uri = json!({"uri":"zapfast://inbox"});
    send(Some(2), "resources/read", uri.clone());
    assert_eq!(
        next()["result"]["contents"][0]["mimeType"],
        "application/json"
    );
    send(Some(3), "resources/subscribe", uri.clone());
    let mut pair = [next(), next()];
    pair.sort_by_key(|m| m.get("method").is_some());
    assert_eq!(pair[0]["id"], 3);
    assert_eq!(pair[1]["method"], "notifications/resources/updated");
    assert_eq!(pair[1]["params"]["uri"], uri["uri"]);
    assert!(!pair[1].to_string().contains("untrusted text"));
    send(Some(4), "resources/unsubscribe", uri);
    assert_eq!(next()["id"], 4);
    send(
        Some(5),
        "tools/call",
        json!({"name":"wait_for_messages","arguments":{"cursor":5}}),
    );
    assert_eq!(
        next()["result"]["structuredContent"]["messages"][0]["id"],
        "example"
    );
    send(
        Some(6),
        "tools/call",
        json!({"name":"wait_for_messages","arguments":{"cursor":6}}),
    );
    send(
        Some(7),
        "tools/call",
        json!({"name":"get_status","arguments":{}}),
    );
    assert_eq!(next()["id"], 7);
    send(
        Some(8),
        "tools/call",
        json!({"name":"get_image","arguments":{"chat":"1234@g.us","id":"example"}}),
    );
    let photo = next();
    assert_eq!(photo["id"], 8);
    assert_eq!(
        photo["result"]["content"][0],
        json!({"type":"image","mimeType":"image/png","data":"cG5n"})
    );
    send(
        None,
        "notifications/cancelled",
        json!({"requestId":6,"reason":"stop waiting"}),
    );
    let cancelled = next();
    assert_eq!(cancelled["id"], 6);
    assert_eq!(
        cancelled["result"]["structuredContent"]["error"],
        "cancelled"
    );
    drop(stdin);
    assert!(child.wait().unwrap().success());
    reader.join().unwrap();
    api.abort();
}
