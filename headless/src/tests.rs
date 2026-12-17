use super::*;
use crate::{
    store::{Message, Store},
    whatsapp::Sender,
};
use anyhow::Result;
use axum::{
    Router,
    http::{HeaderMap, StatusCode},
    routing::post,
};
use ring::hmac;
use serde_json::{Value, json};
use std::{
    path::PathBuf,
    sync::{
        Arc,
        atomic::{AtomicUsize, Ordering},
    },
    time::Instant,
};
use tokio::sync::{RwLock, mpsc};
use whatsapp_rust::prelude::{MessageBuilderExt, MessageField, wa};

const PHONE: &str = "12025550123@s.whatsapp.net";
const LID: &str = "12345@lid";
const TOKEN: &str = "validation-token-0123456789abcdef";
const SECRET: &str = "validation-secret-0123456789abcdef";

fn profile() -> (tempfile::TempDir, PathBuf) {
    let tmp = tempfile::tempdir().unwrap();
    let dir = tmp.path().join("state");
    config::init(&dir).unwrap();
    (tmp, dir)
}

fn fixture(id: &str) -> Message {
    Message {
        chat: PHONE.into(),
        id: id.into(),
        sender: Some(PHONE.into()),
        from_me: false,
        timestamp: 50,
        kind: "text".into(),
        text: Some("private fixture".into()),
    }
}

async fn listen(router: Router) -> String {
    let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    let url = format!("http://{}", listener.local_addr().unwrap());
    tokio::spawn(async move { axum::serve(listener, router).await.unwrap() });
    url
}

struct Fake(AtomicUsize);

#[whatsapp_rust::async_trait]
impl Sender for Fake {
    fn next_id(&self) -> String {
        format!("out-{}", self.0.load(Ordering::SeqCst))
    }
    async fn resolve(&self, chat: String, _: bool) -> Result<(String, Option<(String, String)>)> {
        Ok((chat, None))
    }
    async fn send_text(&self, message: &Message) -> Result<()> {
        self.0.fetch_add(1, Ordering::SeqCst);
        if message.text.as_deref() == Some("ambiguous") {
            bail!("simulated timeout")
        }
        Ok(())
    }
}

fn connected(fake: Arc<Fake>) -> Link {
    let mut link = Link::new("connected");
    link.sender = Some(fake);
    link
}

async fn server(store: Store) -> (String, watch::Sender<Link>) {
    let (tx, rx) = watch::channel(Link::new("syncing"));
    let router = api::router(store, rx, TOKEN.into(), Arc::new(RwLock::new(())));
    (listen(router).await, tx)
}

#[tokio::test]
async fn authentication_qr_expiry_and_privacy_barrier() -> Result<()> {
    let (_tmp, dir) = profile();
    let (url, link) = server(Store::open(&dir, None)?).await;
    let client = config::client(4)?;
    for path in [
        "status",
        "qr",
        "messages",
        "chats",
        "events",
        "images",
        "sends",
        "openapi.json",
    ] {
        let request = || client.get(format!("{url}/v1/{path}"));
        let result = request().send().await?;
        assert_eq!(result.status(), 401);
        assert_eq!(result.headers()["cache-control"], "no-store");
        assert_eq!(
            request()
                .bearer_auth(TOKEN)
                .header("Origin", "null")
                .send()
                .await?
                .status(),
            403
        );
    }
    let get = |path: &str| client.get(format!("{url}/v1/{path}")).bearer_auth(TOKEN);
    let spec = get("openapi.json")
        .send()
        .await?
        .error_for_status()?
        .json::<Value>()
        .await?;
    assert_eq!(spec["openapi"], "3.1.0");
    assert_eq!(
        spec["paths"]["/v1/sends"]["get"]["operationId"],
        "getSendStatus"
    );
    let state = get("status").send().await?.json::<Value>().await?;
    assert_eq!(state["send_enabled"], true);
    assert_eq!(state["openapi"], "/v1/openapi.json");
    assert_eq!(get("chats").send().await?.status(), 503);
    assert_eq!(get("messages?q=test").send().await?.status(), 503);
    let mut pairing = Link::new("pairing");
    pairing.qr = Some((
        Instant::now() + Duration::from_secs(5),
        "synthetic-secret".into(),
    ));
    link.send_replace(pairing.clone());
    assert!(
        !get("status")
            .send()
            .await?
            .text()
            .await?
            .contains("synthetic-secret")
    );
    let qr = get("qr").send().await?;
    assert_eq!(qr.headers()["content-type"], "image/svg+xml");
    assert!(qr.text().await?.contains("<svg"));
    pairing.qr.as_mut().unwrap().0 = Instant::now();
    link.send_replace(pairing);
    assert_eq!(get("qr").send().await?.status(), 409);
    Ok(())
}

#[tokio::test]
async fn authenticated_send_replay_ack_and_search() -> Result<()> {
    let (_tmp, dir) = profile();
    let db = Store::open(&dir, Some("local".into()))?;
    let (url, link) = server(db.clone()).await;
    let fake = Arc::new(Fake(AtomicUsize::new(0)));
    let client = config::client(5)?;
    let send = |key: &str, chat: &str, text: &str| {
        client
            .post(format!("{url}/v1/messages"))
            .bearer_auth(TOKEN)
            .json(&json!({"chat":chat,"text":text,"request_id":key}))
            .send()
    };
    assert_eq!(send("once", PHONE, "hi").await?.status(), 503);
    link.send_replace(connected(fake.clone()));
    for bad in [
        "123",
        "abc@lid",
        "1:4@s.whatsapp.net",
        "status@broadcast",
        "12-3-4@g.us",
        "00000000",
    ] {
        assert_eq!(send("bad", bad, "hi").await?.status(), 400);
    }
    assert_eq!(send("bad", PHONE, " ").await?.status(), 400);
    let response = send("once", "+12025550123", "hi")
        .await?
        .json::<Value>()
        .await?;
    assert_eq!(response["status"], "submitted");
    assert_eq!(response["chat"], PHONE);
    assert_eq!(send("once", PHONE, "bye").await?.status(), 409);
    db.run(|db| {
        db.ack("out-0", Some("12345678@s.whatsapp.net"), true, None)?;
        assert_eq!(db.counts()?["pending"], 0);
        db.ack("out-0", Some(PHONE), true, Some(123))?;
        db.ack("out-0", Some(PHONE), true, Some(124))?;
        assert_eq!(db.counts()?["pending"], 1);
        Ok(())
    })
    .await?;
    let get = |path: &str| {
        client
            .get(format!("{url}/v1/{path}"))
            .bearer_auth(TOKEN)
            .send()
    };
    let rows = get("messages?q=HI").await?.json::<Value>().await?;
    assert_eq!(get("sends").await?.status(), 400);
    assert_eq!(get("sends?request_id=").await?.status(), 400);
    assert_eq!(get("sends?request_id=missing").await?.status(), 404);
    assert_eq!(rows["messages"][0]["timestamp"], 123);
    assert_eq!(get("messages?limit=0").await?.status(), 400);
    assert_eq!(get("chats?limit=101").await?.status(), 200);
    assert_eq!(
        get("chats?offset=1").await?.json::<Value>().await?["chats"],
        json!([])
    );
    assert_eq!(
        send("second", PHONE, "ambiguous")
            .await?
            .json::<Value>()
            .await?["status"],
        "unknown"
    );
    link.send_replace(Link::new("disconnected"));
    assert_eq!(
        get("sends?request_id=once").await?.json::<Value>().await?,
        json!({"id":"out-0","status":"sent"})
    );
    assert_eq!(
        get("sends?request_id=second")
            .await?
            .json::<Value>()
            .await?["status"],
        "unknown"
    );
    assert_eq!(
        send("once", PHONE, "hi").await?.json::<Value>().await?["status"],
        "sent"
    );
    assert_eq!(
        send("second", PHONE, "ambiguous")
            .await?
            .json::<Value>()
            .await?["status"],
        "unknown"
    );
    assert_eq!(fake.0.load(Ordering::SeqCst), 2);
    Ok(())
}

#[tokio::test]
async fn encrypted_restart_negative_ack_and_owner_check() -> Result<()> {
    let (_tmp, dir) = profile();
    let store = Store::open(&dir, Some("destination".into()))?;
    store
        .run(|db| {
            db.bind("owner")?;
            assert!(db.reserve("request", "fingerprint", PHONE, &fixture("id"))?);
            Ok(())
        })
        .await?;
    drop(store);
    let db = Store::open(&dir, Some("destination".into()))?;
    db.run(|db| {
        assert!(db.bind("other").is_err());
        assert_eq!(
            db.lookup("request", "fingerprint")?.unwrap().unwrap()["status"],
            "unknown"
        );
        db.ack("id", None, false, None)?;
        assert_eq!(db.submitted("id", true)?, "rejected");
        assert_eq!(db.messages(Some(PHONE), "", 10, 0)?["messages"], json!([]));
        assert_eq!(db.counts()?["pending"], 1);
        Ok(())
    })
    .await?;
    drop(db);
    let session = dir.join("session.db");
    drop(whatsapp::device(&session).await?);
    for path in [dir.join("headless.db"), session.clone()] {
        let data = std::fs::read(&path)?;
        assert!(data.len() >= 16 && !data.starts_with(b"SQLite format 3"));
        assert!(
            rusqlite::Connection::open(&path)?
                .execute_batch("SELECT * FROM sqlite_master")
                .is_err()
        );
    }
    config::relink(&dir)?;
    assert!(!session.exists());
    assert!(dir.join("headless.db").exists());
    std::fs::write(dir.join("archive.key"), config::random_id()?)?;
    assert!(Store::open(&dir, None).is_err());
    Ok(())
}

#[tokio::test]
async fn lock_and_removal_apply_to_both_chat_ids_and_outbox() -> Result<()> {
    let (_tmp, dir) = profile();
    let db = Store::open(&dir, Some("dest".into()))?;
    db.run(|db| {
        db.record(fixture("1"), true)?;
        db.set_lock(LID, true, 100)?;
        db.alias(PHONE, LID)?;
        db.set_lock(PHONE, false, 50)?;
        assert_eq!(db.counts()?["pending"], 0);
        for id in [PHONE, LID] {
            assert_eq!(db.messages(Some(id), "", 10, 0)?["messages"], json!([]));
            assert!(!db.reserve("key", "hash", id, &fixture("abc"))?);
        }
        db.set_lock(LID, false, 150)?;
        db.record(fixture("2"), true)?;
        db.delete_message(LID, "2", false, None)?;
        db.record(fixture("2"), true)?;
        assert_eq!(db.counts()?["pending"], 0);
        assert_eq!(
            db.messages(Some(LID), "", 10, 0)?["messages"]
                .as_array()
                .unwrap()
                .len(),
            1
        );
        db.clear(PHONE, 60)?;
        db.record(fixture("3"), true)?;
        assert_eq!(db.messages(None, "", 10, 0)?["messages"], json!([]));
        db.timer(LID, true, 80)?;
        assert!(!db.reserve("temp", "hash", PHONE, &fixture("4"))?);
        Ok(())
    })
    .await
}

#[tokio::test]
async fn group_history_preserves_authors_skips_expiring_and_never_fans_out() -> Result<()> {
    let (_tmp, dir) = profile();
    Store::open(&dir, Some("dest".into()))?
        .run(|db| {
            let mut chat = wa::Conversation::default();
            chat.id = "1234@g.us".into();
            for (index, sender) in [
                PHONE,
                "12025550124@s.whatsapp.net",
                "12025550125@s.whatsapp.net",
            ]
            .iter()
            .enumerate()
            {
                let mut key = wa::MessageKey::default();
                key.id = Some("shared-id".into());
                let mut info = wa::WebMessageInfo::default();
                info.key = MessageField::some(key);
                info.message = MessageField::some(wa::Message::text("history"));
                info.participant = Some((*sender).into());
                info.message_timestamp = Some(1);
                if index == 2 {
                    info.ephemeral_duration = Some(60);
                }
                let mut entry = wa::HistorySyncMsg::default();
                entry.message = MessageField::some(info);
                chat.messages.push(entry);
            }
            ingest::history_chat(db, chat)?;
            assert_eq!(
                db.messages(None, "", 5, 0)?["messages"]
                    .as_array()
                    .unwrap()
                    .len(),
                2
            );
            assert_eq!(db.counts()?["pending"], 0);
            Ok(())
        })
        .await
}

#[tokio::test]
async fn webhook_signs_exact_bytes_retries_and_pins_backlog() -> Result<()> {
    let (_tmp, dir) = profile();
    let (tx, mut rx) = mpsc::channel(2);
    let url = listen(Router::new().route(
        "/",
        post(move |headers: HeaderMap, body: String| {
            let tx = tx.clone();
            async move {
                let first = tx.capacity() == 2;
                tx.send((headers, body)).await.unwrap();
                if first {
                    StatusCode::SERVICE_UNAVAILABLE
                } else {
                    StatusCode::NO_CONTENT
                }
            }
        }),
    ))
    .await;
    let hook = webhook::Webhook::new(&url, SECRET)?;
    assert!(webhook::Webhook::new("http://example.org", SECRET).is_err());
    let db = Store::open(&dir, Some(hook.destination()))?;
    db.run(|db| {
        db.record(fixture("1"), true)?;
        db.record(fixture("1"), true)
    })
    .await?;
    let (link, gate) = watch::channel(Link::new("syncing"));
    assert!(!hook.step(&db, &gate).await?);
    link.send_replace(connected(Arc::new(Fake(AtomicUsize::new(0)))));
    db.run(|db| {
        db.conn.execute("UPDATE outbox SET attempts=100", [])?;
        Ok(())
    })
    .await?;
    assert!(hook.step(&db, &gate).await?);
    db.run(|db| {
        assert_eq!(db.counts()?["pending"], 1);
        assert_eq!(db.counts()?["failed"], 0);
        Ok(())
    })
    .await?;
    drop(db);
    let other = webhook::Webhook::new(&format!("{url}/new"), SECRET)?;
    let db = Store::open(&dir, Some(other.destination()))?;
    db.run(|db| {
        assert_eq!(db.counts()?["inactive"], 1);
        db.conn.execute("UPDATE outbox SET next_at=0", [])?;
        Ok(())
    })
    .await?;
    assert!(!other.step(&db, &gate).await?);
    assert!(hook.step(&db, &gate).await?);
    let mut previous = None;
    for _ in 0..2 {
        let (headers, body) = rx.recv().await.unwrap();
        let value: Value = serde_json::from_str(&body)?;
        assert_eq!(value["type"], "message.received");
        assert_eq!(value["id"], headers["x-zapfast-event-id"].to_str()?);
        let sig = hex::decode(
            headers["x-zapfast-signature"]
                .to_str()?
                .strip_prefix("sha256=")
                .unwrap(),
        )?;
        let input = format!("{}.{body}", headers["x-zapfast-timestamp"].to_str()?);
        hmac::verify(
            &hmac::Key::new(hmac::HMAC_SHA256, SECRET.as_bytes()),
            input.as_bytes(),
            &sig,
        )
        .unwrap();
        if let Some(old) = previous {
            assert_eq!(old, body)
        }
        previous = Some(body);
    }
    assert!(!hook.step(&db, &gate).await?);
    Ok(())
}

#[tokio::test]
#[ignore = "contacts WhatsApp only to obtain a temporary pairing QR, never prints it"]
async fn live_pairing_qr() -> Result<()> {
    let (_tmp, dir) = profile();
    let store = Store::open(&dir, None)?;
    let (link, mut rx) = watch::channel(Link::new("starting"));
    let (stop, shutdown) = watch::channel(false);
    let client = config::client(5)?;
    let url = listen(api::router(
        store.clone(),
        rx.clone(),
        TOKEN.into(),
        Arc::new(RwLock::new(())),
    ))
    .await;
    let path = dir.join("session.db");
    let device = tokio::spawn(async move { whatsapp::run(&path, store, link, shutdown).await });
    let result = tokio::time::timeout(Duration::from_secs(45), async {
        while rx.changed().await.is_ok() {
            if rx.borrow().current_qr().is_some() {
                let response = client
                    .get(format!("{url}/v1/qr"))
                    .bearer_auth(TOKEN)
                    .send()
                    .await
                    .unwrap();
                return response.status() == 200 && response.text().await.unwrap().contains("<svg");
            }
        }
        false
    })
    .await;
    stop.send_replace(true);
    device.await??;
    assert!(
        matches!(result, Ok(true)),
        "pairing did not reach a renderable QR"
    );
    Ok(())
}

#[tokio::test]
async fn conflicting_identity_keeps_other_chats_available() -> Result<()> {
    let (_tmp, dir) = profile();
    Store::open(&dir, Some("dest".into()))?
        .run(|db| {
            db.alias(LID, PHONE)?;
            db.record(fixture("one"), true)?;
            db.alias("67890@lid", PHONE)?;
            db.alias(LID, "12025550124@s.whatsapp.net")?;
            db.record(fixture("two"), true)?;
            assert_eq!(db.messages(None, "", 10, 0)?["messages"], json!([]));
            assert_eq!(db.counts()?["pending"], 0);
            let mut other = fixture("three");
            other.chat = "1234@g.us".into();
            db.record(other, true)?;
            assert_eq!(db.messages(None, "", 10, 0)?["messages"][0]["id"], "three");
            Ok(())
        })
        .await
}

#[tokio::test]
async fn clear_uses_last_seen_message_and_delete_preserves_other_group_senders() -> Result<()> {
    let (_tmp, dir) = profile();
    Store::open(&dir, Some("dest".into()))?
        .run(|db| {
            let group = "1234@g.us";
            for sender in [PHONE, "12025550124@s.whatsapp.net"] {
                let mut message = fixture("shared-id");
                message.chat = group.into();
                message.timestamp = 200;
                message.sender = Some(sender.to_owned());
                db.record(message, true)?;
            }
            db.clear(group, whatsapp::removal_point(Some(100), 300))?;
            assert_eq!(db.counts()?["pending"], 2);
            db.alias(PHONE, LID)?;
            db.delete_message(group, "shared-id", false, Some(LID))?;
            assert_eq!(db.counts()?["pending"], 1);
            assert_eq!(
                db.messages(Some(group), "", 10, 0)?["messages"][0]["sender"],
                "12025550124@s.whatsapp.net"
            );
            assert_eq!(
                whatsapp::removal_point(Some(1_700_000_000_000), 42),
                1_700_000_000
            );
            assert_eq!(whatsapp::removal_point(None, 42), 42);
            Ok(())
        })
        .await
}

#[tokio::test]
async fn live_projection_deduplicates_and_honors_revoke_and_alias() -> Result<()> {
    use whatsapp_rust::types::{
        events::InboundMessage,
        message::{MessageInfo, MessageSource},
    };
    let (_tmp, dir) = profile();
    Store::open(&dir, Some("dest".into()))?
        .run(|db| {
            let event = |id: &str, message: wa::Message| {
                let info = MessageInfo {
                    id: id.into(),
                    source: MessageSource {
                        chat: LID.parse().unwrap(),
                        sender: LID.parse().unwrap(),
                        sender_alt: Some(PHONE.parse().unwrap()),
                        ..Default::default()
                    },
                    timestamp: whatsapp_rust::wacore::time::from_secs(100).unwrap(),
                    ..Default::default()
                };
                InboundMessage::builder()
                    .message(Arc::new(message))
                    .info(Arc::new(info))
                    .build()
            };
            let text = event("one", wa::Message::text("fixture"));
            ingest::incoming(db, &text)?;
            ingest::incoming(db, &text)?;
            assert_eq!(db.counts()?["pending"], 1);
            assert_eq!(
                db.messages(Some(PHONE), "", 10, 0)?["messages"][0]["text"],
                "fixture"
            );
            let mut revoke = wa::message::ProtocolMessage::default();
            revoke.r#type = Some(wa::message::protocol_message::Type::REVOKE);
            revoke.key = MessageField::some(wa::MessageKey::default().with_id("one"));
            let mut protocol = wa::Message::default();
            protocol.protocol_message = MessageField::some(revoke);
            ingest::incoming(db, &event("revoke", protocol))?;
            ingest::incoming(db, &text)?;
            assert_eq!(db.counts()?["pending"], 0);
            assert_eq!(db.messages(Some(PHONE), "", 10, 0)?["messages"], json!([]));
            Ok(())
        })
        .await
}

#[tokio::test]
async fn monitor_waits_without_webhook_resumes_and_stops_on_disconnect() -> Result<()> {
    let (_tmp, dir) = profile();
    let db = Store::open(&dir, None)?;
    let (url, link) = server(db.clone()).await;
    let client = config::client(4)?;
    let get = |query: &str| client.get(format!("{url}/v1/{query}")).bearer_auth(TOKEN);
    assert_eq!(get("events").send().await?.status(), 503);
    link.send_replace(connected(Arc::new(Fake(AtomicUsize::new(0)))));
    let status = get("status").send().await?.json::<Value>().await?;
    assert_eq!(status["webhook"]["enabled"], false);
    assert_eq!(status["monitoring"]["enabled"], true);
    assert_eq!(status["monitoring"]["active"], true);
    assert_eq!(status["monitoring"]["cursor"], 0);
    for bad in ["timeout_seconds=-1", "limit=0", "cursor=-1", "chat=invalid"] {
        assert_eq!(get(&format!("events?{bad}")).send().await?.status(), 400);
    }
    assert_eq!(get("events?cursor=1").send().await?.status(), 409);
    let wait = || tokio::spawn(get("events?cursor=0&chat=12025550123&limit=1").send());
    let a = wait();
    let b = wait();
    tokio::time::sleep(Duration::from_millis(50)).await;
    db.run(|db| {
        let tx = db.conn.unchecked_transaction()?;
        db.record(fixture("history"), false)?;
        db.record(
            Message {
                from_me: true,
                ..fixture("sent")
            },
            true,
        )?;
        db.record(
            Message {
                chat: "12025550124@s.whatsapp.net".into(),
                ..fixture("other")
            },
            true,
        )?;
        tx.commit()?;
        Ok(())
    })
    .await?;
    tokio::time::sleep(Duration::from_millis(60)).await;
    assert!(!a.is_finished() && !b.is_finished());
    db.run(|db| {
        let tx = db.conn.unchecked_transaction()?;
        db.record(fixture("history"), true)?;
        db.record(fixture("history"), true)?;
        db.record(fixture("second"), true)?;
        tx.commit()?;
        Ok(())
    })
    .await?;
    for waiter in [a, b] {
        let page = waiter.await??.json::<Value>().await?;
        assert_eq!(page["messages"][0]["id"], "history");
        assert_eq!(page["cursor"], 3);
        assert_eq!(page["has_more"], true);
    }
    let poll = |params: &str| get(&format!("events?timeout_seconds=0&{params}")).send();
    let page = poll("cursor=3").await?.json::<Value>().await?;
    assert_eq!(page["messages"][0]["id"], "second");
    assert_eq!(page["cursor"], 4);
    assert_eq!(page["has_more"], false);
    let all = poll("cursor=0&include_sent=true")
        .await?
        .json::<Value>()
        .await?;
    assert_eq!(all["messages"].as_array().unwrap().len(), 4);
    assert_eq!(
        poll("cursor=4").await?.json::<Value>().await?["messages"],
        json!([])
    );
    assert_eq!(
        poll("limit=1").await?.json::<Value>().await?["messages"],
        json!([])
    );
    let pending = tokio::spawn(get("events?cursor=4").send());
    tokio::time::sleep(Duration::from_millis(50)).await;
    link.send_replace(Link::new("syncing"));
    assert_eq!(pending.await??.status(), 503);
    Ok(())
}

#[tokio::test]
async fn event_cursor_migrates_and_survives_deletes_and_restart() -> Result<()> {
    for version in [0, 1] {
        let (_tmp, dir) = profile();
        let key = config::db_key(&dir.join("archive.key"))?;
        {
            let conn = rusqlite::Connection::open(dir.join("headless.db"))?;
            conn.pragma_update(None, "key", format!("x'{key}'"))?;
            conn.execute_batch("CREATE TABLE messages(chat TEXT NOT NULL,id TEXT NOT NULL,author TEXT NOT NULL,from_me INTEGER NOT NULL,ts INTEGER NOT NULL,body TEXT NOT NULL,live INTEGER NOT NULL,PRIMARY KEY(chat,id,author,from_me));")?;
            for i in 0..3 {
                conn.execute(
                    "INSERT INTO messages VALUES(?1,?2,'',0,50,?3,?4)",
                    rusqlite::params![
                        PHONE,
                        i,
                        serde_json::to_string(&fixture(&i.to_string()))?,
                        i != 1
                    ],
                )?;
            }
            conn.pragma_update(None, "user_version", version)?;
        }
        Store::open(&dir, None)?
            .run(|db| {
                db.chat(PHONE, None, false)?;
                let page = db.events(0, None, false, 20)?;
                assert_eq!(page["cursor"], 3);
                assert_eq!(page["messages"].as_array().unwrap().len(), 2);
                db.delete_message(PHONE, "2", false, None)?;
                let tx = db.conn.unchecked_transaction()?;
                db.record(fixture("rollback"), true)?;
                tx.rollback()?;
                Ok(())
            })
            .await?;
        Store::open(&dir, None)?
            .run(|db| {
                assert_eq!(db.cursor()?, 3);
                db.record(fixture("new"), true)?;
                let page = db.events(3, None, false, 20)?;
                assert_eq!(page["cursor"], 4);
                assert_eq!(page["messages"][0]["id"], "new");
                db.set_lock(PHONE, true, 100)?;
                assert_eq!(db.events(0, None, true, 20)?["messages"], json!([]));
                Ok(())
            })
            .await?;
    }
    Ok(())
}

#[tokio::test]
async fn merging_live_aliases_retires_only_superseded_webhooks() -> Result<()> {
    let (_tmp, dir) = profile();
    Store::open(&dir, Some("dest".into()))?
        .run(|db| {
            for jid in [LID, PHONE] {
                db.record(
                    Message {
                        chat: jid.into(),
                        ..fixture("private")
                    },
                    true,
                )?;
            }
            for sender in [PHONE, LID, "12025550124@s.whatsapp.net"] {
                db.record(
                    Message {
                        chat: "1234@g.us".into(),
                        sender: Some(sender.into()),
                        ..fixture("group")
                    },
                    true,
                )?;
            }
            assert_eq!(db.counts()?["pending"], 5);
            db.alias(LID, PHONE)?;
            let jobs = db
                .conn
                .prepare(
                    "SELECT json_extract(body,'$.data.event_cursor') FROM outbox ORDER BY rowid",
                )?
                .query_map([], |r| r.get::<_, i64>(0))?
                .collect::<rusqlite::Result<Vec<_>>>()?;
            assert_eq!(jobs, [1, 3, 5]);
            let live = db.events(0, None, false, 10)?;
            let cursors = live["messages"]
                .as_array()
                .unwrap()
                .iter()
                .map(|m| m["event_cursor"].as_i64().unwrap())
                .collect::<Vec<_>>();
            assert_eq!(cursors, jobs);
            Ok(())
        })
        .await
}

#[tokio::test]
async fn live_arrival_wins_over_history_when_merging_chat_and_group_author() -> Result<()> {
    let (_tmp, dir) = profile();
    Store::open(&dir, None)?
        .run(|db| {
            db.record(fixture("private"), false)?;
            db.record(
                Message {
                    chat: LID.into(),
                    ..fixture("private")
                },
                true,
            )?;
            let group = Message {
                chat: "12345@g.us".into(),
                ..fixture("group")
            };
            db.record(group.clone(), false)?;
            db.record(
                Message {
                    sender: Some(LID.into()),
                    ..group.clone()
                },
                true,
            )?;
            db.alias(LID, PHONE)?;
            db.record(fixture("private"), true)?;
            db.record(group, true)?;
            let page = db.events(0, None, false, 20)?;
            assert_eq!(page["cursor"], 2);
            assert_eq!(page["messages"][0]["chat"], PHONE);
            assert_eq!(page["messages"][1]["id"], "group");
            Ok(())
        })
        .await
}

#[tokio::test]
async fn phone_filter_uses_registration_even_when_both_spellings_exist() -> Result<()> {
    const TYPED: &str = "5511999990000@s.whatsapp.net";
    const REGISTERED: &str = "551199990000@s.whatsapp.net";
    struct Registration(Store, AtomicUsize);
    #[whatsapp_rust::async_trait]
    impl Sender for Registration {
        fn next_id(&self) -> String {
            panic!("reads must not send")
        }
        async fn send_text(&self, _: &Message) -> Result<()> {
            panic!("reads must not send")
        }
        async fn resolve(
            &self,
            chat: String,
            phone: bool,
        ) -> Result<(String, Option<(String, String)>)> {
            assert!(phone);
            assert_eq!(chat, TYPED);
            self.1.fetch_add(1, Ordering::SeqCst);
            // New incoming message during the registration round trip.
            self.0
                .run(|db| {
                    db.record(
                        Message {
                            chat: REGISTERED.into(),
                            ..fixture("right")
                        },
                        true,
                    )
                })
                .await?;
            Ok((REGISTERED.into(), None))
        }
    }
    let (_tmp, dir) = profile();
    let db = Store::open(&dir, None)?;
    db.run(|db| {
        db.record(
            Message {
                chat: TYPED.into(),
                ..fixture("other")
            },
            true,
        )
    })
    .await?;
    let lookup = Arc::new(Registration(db.clone(), AtomicUsize::new(0)));
    let (url, link) = server(db.clone()).await;
    let mut ready = Link::new("connected");
    ready.sender = Some(lookup.clone());
    link.send_replace(ready);
    let client = config::client(4)?;
    let get = |path: &str| {
        client
            .get(format!("{url}/v1/{path}"))
            .bearer_auth(TOKEN)
            .send()
    };
    let first = get("events?timeout_seconds=0&chat=5511999990000")
        .await?
        .json::<Value>()
        .await?;
    assert_eq!(first["messages"][0]["id"], "right");
    assert_eq!(first["cursor"], 2);
    for path in [
        "messages?chat=%2B5511999990000",
        "events?chat=5511999990000&cursor=0&timeout_seconds=0",
        "messages?chat=551199990000@s.whatsapp.net",
    ] {
        let page = get(path).await?.json::<Value>().await?;
        assert_eq!(page["messages"].as_array().unwrap().len(), 1);
        assert_eq!(page["messages"][0]["id"], "right");
    }
    let exact = get("messages?chat=5511999990000@s.whatsapp.net")
        .await?
        .json::<Value>()
        .await?;
    assert_eq!(exact["messages"][0]["id"], "other");
    db.run(|db| db.set_lock(TYPED, true, 100)).await?;
    for path in [
        "messages?chat=5511999990000",
        "events?chat=5511999990000&cursor=0&timeout_seconds=0",
    ] {
        assert_eq!(
            get(path).await?.json::<Value>().await?["messages"],
            json!([])
        );
    }
    assert_eq!(lookup.1.load(Ordering::SeqCst), 1);
    Ok(())
}

#[tokio::test]
async fn parallel_sends_only_coordinate_identical_requests() -> Result<()> {
    struct Concurrent {
        pair: tokio::sync::Barrier,
        resolves: AtomicUsize,
        sends: AtomicUsize,
        ids: AtomicUsize,
    }
    #[whatsapp_rust::async_trait]
    impl Sender for Concurrent {
        fn next_id(&self) -> String {
            self.ids.fetch_add(1, Ordering::SeqCst).to_string()
        }
        async fn resolve(
            &self,
            chat: String,
            _: bool,
        ) -> Result<(String, Option<(String, String)>)> {
            self.resolves.fetch_add(1, Ordering::SeqCst);
            self.pair.wait().await;
            Ok((chat, None))
        }
        async fn send_text(&self, _: &Message) -> Result<()> {
            self.sends.fetch_add(1, Ordering::SeqCst);
            Ok(())
        }
    }
    let (_tmp, dir) = profile();
    let (url, link) = server(Store::open(&dir, None)?).await;
    let fake = Arc::new(Concurrent {
        pair: tokio::sync::Barrier::new(2),
        resolves: 0.into(),
        sends: 0.into(),
        ids: 0.into(),
    });
    let mut ready = Link::new("connected");
    ready.sender = Some(fake.clone());
    link.send_replace(ready);
    let client = config::client(6)?;
    let send = |key: &str| {
        client
            .post(format!("{url}/v1/messages"))
            .bearer_auth(TOKEN)
            .json(&json!({"chat":PHONE,"text":"texto".repeat(16000),"request_id":key}))
            .send()
    };
    let key = "chave / longa".repeat(30);
    let (a, b, c) = tokio::join!(send(&key), send(&key), send("other"));
    let first = a?.error_for_status()?.json::<Value>().await?;
    let duplicate = b?.error_for_status()?.json::<Value>().await?;
    let other = c?.error_for_status()?.json::<Value>().await?;
    assert_eq!(first["id"], duplicate["id"]);
    assert_ne!(first["replayed"], duplicate["replayed"]);
    assert_ne!(first["id"], other["id"]);
    assert_eq!(fake.sends.load(Ordering::SeqCst), 2);
    assert_eq!(fake.resolves.load(Ordering::SeqCst), 2);
    Ok(())
}

#[tokio::test]
async fn all_matches_without_page_size_and_no_wait_ceiling() -> Result<()> {
    let (_tmp, dir) = profile();
    let db = Store::open(&dir, None)?;
    db.run(|db| {
        let tx = db.conn.unchecked_transaction()?;
        for i in 0..130 {
            db.record(
                Message {
                    text: Some("x".repeat(350)),
                    ..fixture(&i.to_string())
                },
                true,
            )?;
        }
        tx.commit()?;
        Ok(())
    })
    .await?;
    let (url, link) = server(db).await;
    link.send_replace(connected(Arc::new(Fake(AtomicUsize::new(0)))));
    let client = config::client(5)?;
    for path in [
        "events?cursor=0&timeout_seconds=3600",
        "events?cursor=0&timeout_seconds=18446744073709551615&limit=9223372036854775807",
        "events?cursor=0",
        &format!("messages?q={}", "x".repeat(300)),
    ] {
        let page = client
            .get(format!("{url}/v1/{path}"))
            .bearer_auth(TOKEN)
            .send()
            .await?
            .error_for_status()?
            .json::<Value>()
            .await?;
        assert_eq!(page["messages"].as_array().unwrap().len(), 130);
    }
    Ok(())
}

fn png() -> Vec<u8> {
    use base64::{Engine, engine::general_purpose::STANDARD};
    STANDARD.decode("iVBORw0KGgoAAAANSUhEUgAAAAEAAAABCAQAAAC1HAwCAAAAC0lEQVR42mNk+A8AAQUBAScY42YAAAAASUVORK5CYII=").unwrap()
}

fn photo_message() -> wa::Message {
    use ring::digest;
    let image = wa::message::ImageMessage::default()
        .with_direct_path("/private-cdn-reference")
        .with_file_length(png().len() as u64)
        .with_file_sha256(digest::digest(&digest::SHA256, &png()).as_ref().to_vec())
        .with_file_enc_sha256(vec![23u8; 32])
        .with_media_key(vec![42u8; 32])
        .with_caption("caption");
    let mut raw = wa::Message::default();
    raw.image_message = MessageField::some(image);
    raw
}

fn photo_event(
    id: &str,
    raw: wa::Message,
    recovered: bool,
) -> whatsapp_rust::types::events::InboundMessage {
    use whatsapp_rust::types::{
        events::InboundMessage,
        message::{MessageInfo, MessageSource},
    };
    let info = MessageInfo {
        id: id.into(),
        source: MessageSource {
            chat: LID.parse().unwrap(),
            sender: LID.parse().unwrap(),
            sender_alt: Some(PHONE.parse().unwrap()),
            ..Default::default()
        },
        timestamp: whatsapp_rust::wacore::time::from_secs(100).unwrap(),
        unavailable_request_id: recovered.then(|| "phone-reply".into()),
        ..Default::default()
    };
    InboundMessage::builder()
        .message(Arc::new(raw))
        .info(Arc::new(info))
        .build()
}

struct Photos {
    store: Store,
    downloads: AtomicUsize,
    requests: AtomicUsize,
}

#[whatsapp_rust::async_trait]
impl media::ImageSource for Photos {
    async fn download_image(&self, _: &media::ImageRef, message: &Message) -> Result<Vec<u8>> {
        self.downloads.fetch_add(1, Ordering::SeqCst);
        let mut bytes = png();
        if message.id == "lock" {
            self.store.run(|db| db.set_lock(PHONE, true, 1000)).await?;
        } else if message.id == "corrupt" {
            bytes[20] ^= 1;
        }
        Ok(bytes)
    }
    async fn recover_image(self: Arc<Self>, _: &Message) -> Result<()> {
        self.requests.fetch_add(1, Ordering::SeqCst);
        Ok(())
    }
}

#[tokio::test]
async fn history_and_live_events_give_the_agent_usable_image_arguments() -> Result<()> {
    let (_tmp, dir) = profile();
    let store = Store::open(&dir, None)?;
    store
        .run(|db| {
            ingest::incoming(db, &photo_event("photo", photo_message(), false))?;
            db.record(fixture("plain"), true)?;
            db.record(
                Message {
                    kind: "document".into(),
                    ..fixture("file")
                },
                true,
            )
        })
        .await?;
    let (url, link) = server(store.clone()).await;
    let photos = Arc::new(Photos {
        store: store.clone(),
        downloads: AtomicUsize::new(0),
        requests: AtomicUsize::new(0),
    });
    let mut ready = connected(Arc::new(Fake(AtomicUsize::new(0))));
    ready.media = Some(photos.clone());
    link.send_replace(ready);
    let client = config::client(5)?;
    let get = |path: &str| client.get(format!("{url}/v1/{path}")).bearer_auth(TOKEN);
    for path in [
        "messages?limit=10",
        "events?cursor=0&timeout_seconds=0&limit=1",
    ] {
        let response = get(path)
            .query(&[("chat", PHONE)])
            .send()
            .await?
            .error_for_status()?
            .json::<Value>()
            .await?;
        let messages = response["messages"].as_array().unwrap();
        let photo = messages.iter().find(|m| m["kind"] == "image").unwrap();
        assert!(
            messages
                .iter()
                .filter(|m| m["kind"] != "image")
                .all(|m| m.get("image").is_none())
        );
        assert_eq!(photo["image"]["tool"], "get_image");
        assert!(
            response["image_access"]["mcp"]
                .as_str()
                .unwrap()
                .contains("get_image")
        );
        assert!(!response.to_string().contains("private-cdn-reference"));
        assert_eq!(photos.requests.load(Ordering::SeqCst), 0);
        let args: api::GetImage = serde_json::from_value(photo["image"]["arguments"].clone())?;
        assert_eq!(args.sender.as_deref(), Some(LID));
        assert_eq!(args.from_me, Some(false));
        assert_eq!(
            get("images")
                .query(&args)
                .send()
                .await?
                .error_for_status()?
                .bytes()
                .await?,
            png()
        );
    }
    assert_eq!(photos.downloads.load(Ordering::SeqCst), 1);
    store
        .run(|db| db.delete_message(PHONE, "photo", false, None))
        .await?;
    let page = get("messages")
        .query(&[("chat", PHONE)])
        .send()
        .await?
        .error_for_status()?
        .json::<Value>()
        .await?;
    assert!(page.get("image_access").is_none());
    Ok(())
}

#[tokio::test]
async fn images_verify_before_cache_and_recheck_visibility_after_download() -> Result<()> {
    let (_tmp, dir) = profile();
    let store = Store::open(&dir, Some("dest".into()))?;
    store.run(|db| {
        for id in ["photo","lock","corrupt"] {
            ingest::incoming(db, &photo_event(id,photo_message(),false))?;
        }
        let page = db.events(0,None,false,10)?;
        assert_eq!(page["messages"][0]["kind"], "image");
        assert_eq!(page["messages"][0]["text"], "caption");
        assert!(!page.to_string().contains("private-cdn-reference"));
        let leaked:bool = db.conn.query_row("SELECT EXISTS(SELECT 1 FROM outbox WHERE body LIKE '%private-cdn-reference%' OR body LIKE '%media_key%')",[],|r| r.get(0))?;
        assert!(!leaked);
        Ok(())
    }).await?;
    let photos = Arc::new(Photos {
        store: store.clone(),
        downloads: AtomicUsize::new(0),
        requests: AtomicUsize::new(0),
    });
    let (url, link) = server(store.clone()).await;
    let client = config::client(5)?;
    let get = |id: &str| {
        client
            .get(format!("{url}/v1/images"))
            .query(&[("chat", PHONE), ("id", id)])
            .bearer_auth(TOKEN)
    };
    assert_eq!(get("photo").send().await?.status(), 503);
    let mut ready = connected(Arc::new(Fake(AtomicUsize::new(0))));
    ready.media = Some(photos.clone());
    link.send_replace(ready);
    assert_eq!(
        get("photo")
            .query(&[("from_me", true)])
            .send()
            .await?
            .status(),
        404
    );
    for _ in 0..2 {
        let result = get("photo").query(&[("sender", PHONE)]).send().await?;
        assert_eq!(result.status(), 200);
        assert_eq!(result.headers()["content-type"], "image/png");
        assert_eq!(result.headers()["cache-control"], "no-store");
        assert_eq!(result.bytes().await?, png());
    }
    assert_eq!(photos.downloads.load(Ordering::SeqCst), 1);
    Store::open(&dir, None)?
        .run(|db| {
            let image = db.image(PHONE, "photo", None, None, true)?.unwrap();
            assert_eq!(image.data, Some(png()));
            Ok(())
        })
        .await?;
    store
        .run(|db| db.delete_message(PHONE, "photo", false, None))
        .await?;
    assert_eq!(get("photo").send().await?.status(), 404);
    assert_eq!(get("corrupt").send().await?.status(), 415);
    store
        .run(|db| {
            assert!(
                db.image(PHONE, "corrupt", None, None, true)?
                    .unwrap()
                    .data
                    .is_none()
            );
            Ok(())
        })
        .await?;
    assert_eq!(get("lock").send().await?.status(), 404);
    assert_eq!(get("lock").send().await?.status(), 404);
    assert_eq!(photos.downloads.load(Ordering::SeqCst), 3);
    Ok(())
}

#[tokio::test]
async fn image_recovery_preserves_history_cursor_until_a_real_live_arrival() -> Result<()> {
    let (_tmp, dir) = profile();
    let store = Store::open(&dir, Some("dest".into()))?;
    store
        .run(|db| {
            db.record(
                Message {
                    kind: "image".into(),
                    ..fixture("old")
                },
                false,
            )
        })
        .await?;
    let (url, link) = server(store.clone()).await;
    let photos = Arc::new(Photos {
        store: store.clone(),
        downloads: AtomicUsize::new(0),
        requests: AtomicUsize::new(0),
    });
    let mut ready = connected(Arc::new(Fake(AtomicUsize::new(0))));
    ready.media = Some(photos.clone());
    link.send_replace(ready);
    let client = config::client(5)?;
    let get = || {
        client
            .get(format!("{url}/v1/images"))
            .query(&[("chat", PHONE), ("id", "old")])
            .bearer_auth(TOKEN)
    };
    let pending = get().send().await?;
    assert_eq!(pending.status(), 202);
    assert_eq!(
        pending.json::<Value>().await?["error"],
        "image_sync_pending"
    );
    assert_eq!(photos.requests.load(Ordering::SeqCst), 1);
    store
        .run(|db| {
            for _ in 0..2 {
                ingest::incoming(db, &photo_event("old", photo_message(), true))?;
            }
            assert_eq!(db.cursor()?, 0);
            assert_eq!(db.counts()?["pending"], 0);
            Ok(())
        })
        .await?;
    assert_eq!(get().send().await?.bytes().await?, png());
    store
        .run(|db| {
            for recovered in [false, true, false] {
                ingest::incoming(db, &photo_event("old", photo_message(), recovered))?;
            }
            assert_eq!(db.cursor()?, 1);
            assert_eq!(db.counts()?["pending"], 1);
            assert_eq!(
                db.image(PHONE, "old", None, None, true)?.unwrap().data,
                Some(png())
            );
            Ok(())
        })
        .await
}

#[tokio::test]
async fn album_photos_and_group_authors_resolve_without_guessing() -> Result<()> {
    use whatsapp_rust::wacore::proto_helpers::wrap_as_album_child;
    let (_tmp, dir) = profile();
    Store::open(&dir, None)?
        .run(|db| {
            let album =
                wrap_as_album_child(photo_message(), wa::MessageKey::default().with_id("album"));
            ingest::incoming(db, &photo_event("child", album, false))?;
            assert!(
                db.image(PHONE, "child", None, None, true)?
                    .unwrap()
                    .reference
                    .is_some()
            );
            let group = "1234@g.us";
            let other = "12025550124@s.whatsapp.net";
            for sender in [LID, other] {
                let mut event = photo_event("shared", photo_message(), false);
                let source = &mut Arc::make_mut(&mut event.info).source;
                source.chat = group.parse()?;
                source.is_group = true;
                source.sender = sender.parse()?;
                source.sender_alt = if sender == LID {
                    Some(PHONE.parse()?)
                } else {
                    None
                };
                ingest::incoming(db, &event)?;
            }
            assert!(db.image(group, "shared", None, None, false)?.is_none());
            let page = db.messages(Some(group), "", 10, 0)?;
            let selected = page["messages"]
                .as_array()
                .unwrap()
                .iter()
                .find(|m| m["sender"] == LID)
                .unwrap();
            let args: api::GetImage =
                serde_json::from_value(selected["image"]["arguments"].clone())?;
            let fetch = || {
                db.image(
                    &args.chat,
                    &args.id,
                    args.from_me,
                    args.sender.as_deref(),
                    false,
                )
            };
            assert_eq!(fetch()?.unwrap().message.sender.as_deref(), Some(LID));
            assert!(
                db.image(group, "shared", Some(false), Some(PHONE), false)?
                    .is_some()
            );
            db.delete_message(group, "shared", false, Some(PHONE))?;
            assert!(fetch()?.is_none());
            assert!(db.image(group, "shared", None, Some(LID), false)?.is_none());
            assert_eq!(
                db.image(group, "shared", None, None, false)?
                    .unwrap()
                    .message
                    .sender
                    .as_deref(),
                Some(other)
            );
            Ok(())
        })
        .await
}

#[tokio::test]
async fn nested_private_images_and_history_revocations_are_unavailable() -> Result<()> {
    let (_tmp, dir) = profile();
    Store::open(&dir, None)?
        .run(|db| {
            for once in [true, false] {
                let mut inner = wa::message::FutureProofMessage::default();
                inner.message = MessageField::some(photo_message());
                let mut envelope = wa::Message::default();
                if once {
                    envelope.view_once_message_v2 = MessageField::some(inner);
                } else {
                    envelope.ephemeral_message = MessageField::some(inner);
                }
                let mut copy = wa::message::DeviceSentMessage::default();
                copy.message = MessageField::some(envelope);
                let mut raw = wa::Message::default();
                raw.device_sent_message = MessageField::some(copy);
                ingest::incoming(db, &photo_event("hidden", raw, false))?;
                assert!(db.image(PHONE, "hidden", None, None, true)?.is_none());
            }
            ingest::incoming(db, &photo_event("deleted", photo_message(), false))?;
            let mut info = wa::WebMessageInfo::default();
            info.key = MessageField::some(wa::MessageKey::default().with_id("deleted"));
            info.message_stub_type = Some(wa::web_message_info::StubType::REVOKE);
            let mut entry = wa::HistorySyncMsg::default();
            entry.message = MessageField::some(info);
            let mut chat = wa::Conversation::default();
            chat.id = PHONE.into();
            chat.messages.push(entry);
            ingest::history_chat(db, chat)?;
            ingest::incoming(db, &photo_event("deleted", photo_message(), true))?;
            assert!(db.image(PHONE, "deleted", None, None, true)?.is_none());
            Ok(())
        })
        .await
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn chatbot_uses_signed_webhooks_and_http_without_duplicate_replies() -> Result<()> {
    use std::io::{BufRead, BufReader, Write};
    use std::process::{Command, Stdio};

    let (_tmp, dir) = profile();
    let python = if cfg!(windows) { "python" } else { "python3" };
    let mut bot = Command::new(python)
        .args(["-I", "-B", "tests/chatbot_smoke.py"])
        .env("ZAPFAST_DIR", &dir)
        .env("ZAPFAST_TOKEN", TOKEN)
        .env("ZAPFAST_PORT", "0")
        .env("ZAPFAST_WEBHOOK_SECRET", SECRET)
        .stdin(Stdio::piped())
        .stdout(Stdio::piped())
        .spawn()?;
    let mut port = String::new();
    BufReader::new(bot.stdout.take().unwrap()).read_line(&mut port)?;
    let webhook_port: u16 = port.trim().parse()?;
    let hook = webhook::Webhook::new(&format!("http://127.0.0.1:{webhook_port}/events"), SECRET)?;
    let db = Store::open(&dir, Some(hook.destination()))?;
    let (url, link) = server(db.clone()).await;
    let sender = Arc::new(Fake(AtomicUsize::new(0)));
    let photos = Arc::new(Photos {
        store: db.clone(),
        downloads: AtomicUsize::new(0),
        requests: AtomicUsize::new(0),
    });
    let mut ready = connected(sender.clone());
    ready.media = Some(photos.clone());
    link.send_replace(ready);
    db.run(|db| {
        let mut image = photo_message();
        image.image_message.as_option_mut().unwrap().caption = Some("/foto".into());
        ingest::incoming(db, &photo_event("photo", image, false))?;
        for (id, from_me, text) in [
            ("ping", false, "/ping"),
            ("own", true, "/ping"),
            ("ignore", false, "hello"),
        ] {
            db.record(
                Message {
                    from_me,
                    text: Some(text.into()),
                    ..fixture(id)
                },
                true,
            )?;
        }
        let first: String =
            db.conn
                .query_row("SELECT body FROM outbox ORDER BY rowid LIMIT 1", [], |r| {
                    r.get(0)
                })?;
        let event: Value = serde_json::from_str(&first)?;
        assert_eq!(event["data"], db.events(0, None, false, 1)?["messages"][0]);
        assert_eq!(
            event["data"],
            db.messages(Some(PHONE), "/foto", 1, 0)?["messages"][0]
        );
        assert_eq!(event["data"]["image"]["endpoint"], "/v1/images");
        assert_eq!(event["data"]["image"]["method"], "GET");
        assert!(!first.contains("private-cdn-reference"));
        Ok(())
    })
    .await?;
    let gate = link.subscribe();
    for _ in 0..4 {
        assert!(hook.step(&db, &gate).await?);
    }
    db.run(|db| {
        assert_eq!(db.counts()?["pending"], 0);
        Ok(())
    })
    .await?;
    writeln!(
        bot.stdin.take().unwrap(),
        "{}",
        url.strip_prefix("http://127.0.0.1:").unwrap()
    )?;
    let exit = tokio::task::spawn_blocking(move || bot.wait()).await??;
    assert!(exit.success());
    assert_eq!(sender.0.load(Ordering::SeqCst), 2);
    assert_eq!(photos.downloads.load(Ordering::SeqCst), 1);
    db.run(|db| {
        let replies = db
            .conn
            .prepare("SELECT json_extract(pending,'$.text') FROM sends ORDER BY rowid")?
            .query_map([], |row| row.get::<_, String>(0))?
            .collect::<rusqlite::Result<Vec<_>>>()?;
        assert_eq!(
            replies,
            [
                "pong".to_string(),
                format!("Foto recebida (image/png, {} bytes).", png().len())
            ]
        );
        Ok(())
    })
    .await
}
