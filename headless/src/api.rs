use std::{sync::Arc, time::Duration};

use axum::{
    Json, Router,
    extract::{
        DefaultBodyLimit, Query, Request, State,
        rejection::{JsonRejection, QueryRejection},
    },
    http::{StatusCode, header},
    middleware::{self, Next},
    response::{IntoResponse, Response},
    routing::get,
};
use qrcode::{
    QrCode,
    render::{svg, unicode::Dense1x2},
};
use ring::digest;
use rmcp::schemars;
use serde::{Deserialize, Serialize};
use serde_json::{Value, json};
use subtle::ConstantTimeEq;
use tokio::sync::{Mutex, watch};

use crate::{
    store::{Message, Store, now},
    whatsapp::{Link, valid_chat},
};

#[derive(Clone)]
struct App {
    db: Store,
    link: watch::Receiver<Link>,
    sends: Arc<Mutex<()>>,
}

#[derive(Serialize, Deserialize, schemars::JsonSchema)]
#[serde(deny_unknown_fields)]
pub struct Chats {
    /// Optional part of a chat name or JID.
    pub q: Option<String>,
    /// 1 to 100, default 30.
    pub limit: Option<u32>,
    pub offset: Option<u32>,
}

#[derive(Serialize, Deserialize, schemars::JsonSchema)]
#[serde(deny_unknown_fields)]
pub struct Messages {
    /// Chat JID from list_chats or international phone. Omit only for cross-chat search.
    pub chat: Option<String>,
    /// Text to search. Required if chat is omitted.
    pub q: Option<String>,
    /// 1 to 100, default 30.
    pub limit: Option<u32>,
    pub offset: Option<u32>,
}

#[derive(Serialize, Deserialize, schemars::JsonSchema)]
#[serde(deny_unknown_fields)]
pub struct Events {
    /// Last cursor returned by wait_for_messages or get_status.monitoring. Omit to start now.
    pub cursor: Option<i64>,
    /// Limit to one conversation by JID or international phone. Keep the same filter across waits.
    pub chat: Option<String>,
    /// Include outgoing messages, including sends from other linked devices. Default false.
    pub include_sent: Option<bool>,
    /// Max seconds to wait, from 0 (return immediately) to 30. Default 20.
    pub timeout_seconds: Option<u32>,
    /// 1 to 100, default 30.
    pub limit: Option<u32>,
}

#[derive(Serialize, Deserialize, schemars::JsonSchema)]
#[serde(deny_unknown_fields)]
pub struct SendText {
    /// Destination JID from list_chats or international phone with country code.
    pub chat: String,
    /// Plain text, up to 16384 UTF-8 bytes.
    pub text: String,
    /// Unique per intended send. Reuse this exact key if the result is uncertain.
    pub request_id: String,
}

#[derive(Debug)]
struct Error(StatusCode, &'static str);

impl IntoResponse for Error {
    fn into_response(self) -> Response {
        (self.0, Json(json!({"error":self.1}))).into_response()
    }
}

impl From<anyhow::Error> for Error {
    fn from(_: anyhow::Error) -> Self {
        Self(StatusCode::INTERNAL_SERVER_ERROR, "storage_error")
    }
}

const INVALID: Error = Error(StatusCode::BAD_REQUEST, "invalid_request");
const BUSY: Error = Error(StatusCode::TOO_MANY_REQUESTS, "send_busy");
type Reply = Result<Json<Value>, Error>;

pub fn router(
    db: Store,
    link: watch::Receiver<Link>,
    token: String,
    sends: Arc<Mutex<()>>,
) -> Router {
    Router::new()
        .route("/v1/status", get(status))
        .route("/v1/qr", get(qr))
        .route("/v1/chats", get(chats))
        .route("/v1/events", get(events))
        .route("/v1/messages", get(messages).post(send))
        .layer(DefaultBodyLimit::max(64 * 1024))
        .layer(middleware::from_fn_with_state(
            Arc::new(format!("Bearer {token}")),
            auth,
        ))
        .with_state(App { db, link, sends })
}

async fn auth(State(expected): State<Arc<String>>, req: Request, next: Next) -> Response {
    let headers = req.headers();
    let mut credentials = headers.get_all(header::AUTHORIZATION).iter();
    let valid = credentials
        .next()
        .is_some_and(|header| bool::from(header.as_bytes().ct_eq(expected.as_bytes())))
        && credentials.next().is_none();
    let mut response = if !valid {
        Error(StatusCode::UNAUTHORIZED, "unauthorized").into_response()
    } else if headers.contains_key(header::ORIGIN) {
        Error(StatusCode::FORBIDDEN, "browser_origin_not_allowed").into_response()
    } else {
        next.run(req).await
    };
    response
        .headers_mut()
        .insert(header::CACHE_CONTROL, "no-store".parse().unwrap());
    response
}

async fn status(State(app): State<App>) -> Reply {
    let (queue, cursor) = app.db.run(|db| Ok((db.counts()?, db.cursor()?))).await?;
    let link = app.link.borrow();
    Ok(Json(
        json!({"state":link.state,"me":link.me,"qr_available":link.current_qr().is_some(),
               "monitoring":{"enabled":true,"active":link.sender.is_some(),"cursor":cursor,
                             "tool":"wait_for_messages","endpoint":"/v1/events"},
               "webhook":queue}),
    ))
}

#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
struct QrFormat {
    format: Option<String>,
}

async fn qr(
    State(app): State<App>,
    params: Result<Query<QrFormat>, QueryRejection>,
) -> Result<Response, Error> {
    let params = params.map_err(|_| INVALID)?.0;
    let code = app
        .link
        .borrow()
        .current_qr()
        .map(str::to_owned)
        .ok_or(Error(StatusCode::CONFLICT, "qr_unavailable"))?;
    let qr = QrCode::new(code)
        .map_err(|_| Error(StatusCode::INTERNAL_SERVER_ERROR, "qr_encoding_failed"))?;
    match params.format.as_deref() {
        None | Some("svg") => Ok((
            [(header::CONTENT_TYPE, "image/svg+xml")],
            qr.render::<svg::Color>().min_dimensions(400, 400).build(),
        )
            .into_response()),
        Some("terminal") => Ok(qr
            .render::<Dense1x2>()
            .dark_color(Dense1x2::Light)
            .light_color(Dense1x2::Dark)
            .build()
            .into_response()),
        _ => Err(INVALID),
    }
}

fn page(
    q: Option<String>,
    limit: Option<u32>,
    offset: Option<u32>,
) -> Result<(String, u32, u32), Error> {
    let q = q.unwrap_or_default().trim().to_owned();
    let limit = limit.unwrap_or(30);
    if !(1..=100).contains(&limit) || q.len() > 256 || q.contains('\0') {
        return Err(INVALID);
    }
    Ok((q, limit, offset.unwrap_or_default()))
}

async fn chats(State(app): State<App>, params: Result<Query<Chats>, QueryRejection>) -> Reply {
    if app.link.borrow().sender.is_none() {
        return Err(Error(StatusCode::SERVICE_UNAVAILABLE, "not_ready"));
    }
    let p = params.map_err(|_| INVALID)?.0;
    let (q, limit, offset) = page(p.q, p.limit, p.offset)?;
    Ok(Json(
        app.db.run(move |db| db.chats(&q, limit, offset)).await?,
    ))
}

fn normalize(input: &str) -> Result<String, Error> {
    let jid = if input.contains('@') {
        input.to_owned()
    } else {
        format!(
            "{}@s.whatsapp.net",
            input.strip_prefix('+').unwrap_or(input)
        )
    };
    valid_chat(&jid).then_some(jid).ok_or(INVALID)
}

#[derive(Clone, Default)]
struct ReadFilter {
    target: Option<String>,
    typed: Option<String>,
}

impl ReadFilter {
    // The target's visibility is checked in the underlying SQL. Also guard the
    // typed identity if registration redirected us to another phone.
    fn hidden(&self, db: &crate::store::Database) -> anyhow::Result<bool> {
        match &self.typed {
            Some(typed) if Some(typed) != self.target.as_ref() => db.restricted(typed),
            _ => Ok(false),
        }
    }
}

// WhatsApp can register a different phone than the digits typed (e.g. Brazil's
// ninth digit). Never guess a variant or merge two phone identities locally.
async fn read_chat(db: &Store, link: &Link, input: Option<&str>) -> Result<ReadFilter, Error> {
    let Some(raw) = input else {
        return Ok(ReadFilter::default());
    };
    let typed = normalize(raw)?;
    if raw.contains('@') {
        return Ok(ReadFilter {
            target: Some(typed),
            typed: None,
        });
    }
    const TTL: Duration = Duration::from_secs(300);
    if let Some((at, target)) = link.read_numbers.lock().await.get(&typed)
        && at.elapsed() < TTL
    {
        return Ok(ReadFilter {
            target: Some(target.clone()),
            typed: Some(typed),
        });
    }
    let sender = link
        .sender
        .as_ref()
        .ok_or(Error(StatusCode::SERVICE_UNAVAILABLE, "not_ready"))?;
    let unavailable = || Error(StatusCode::BAD_GATEWAY, "destination_unavailable");
    let (target, pair) =
        tokio::time::timeout(Duration::from_secs(4), sender.resolve(typed.clone(), true))
            .await
            .map_err(|_| unavailable())?
            .map_err(|_| unavailable())?;
    if let Some((lid, pn)) = pair {
        db.run(move |db| {
            let tx = db.conn.unchecked_transaction()?;
            db.alias(&lid, &pn)?;
            tx.commit()?;
            Ok(())
        })
        .await?;
    }
    let mut cache = link.read_numbers.lock().await;
    if cache.len() >= 256 {
        cache.retain(|_, (time, _)| time.elapsed() < TTL);
    }
    if cache.len() < 256 {
        cache.insert(typed.clone(), (std::time::Instant::now(), target.clone()));
    }
    Ok(ReadFilter {
        target: Some(target),
        typed: Some(typed),
    })
}

async fn messages(
    State(mut app): State<App>,
    params: Result<Query<Messages>, QueryRejection>,
) -> Reply {
    let link = app.link.borrow_and_update().clone();
    if link.sender.is_none() {
        return Err(Error(StatusCode::SERVICE_UNAVAILABLE, "not_ready"));
    }
    let p = params.map_err(|_| INVALID)?.0;
    let (q, limit, offset) = page(p.q, p.limit, p.offset)?;
    let chat = read_chat(&app.db, &link, p.chat.as_deref()).await?;
    if q.is_empty() && chat.target.is_none() {
        return Err(INVALID);
    }
    let result = app
        .db
        .run(move |db| {
            if chat.hidden(db)? {
                return Ok(json!({"messages":[]}));
            }
            db.messages(chat.target.as_deref(), &q, limit, offset)
        })
        .await?;
    if app.link.has_changed().unwrap_or(true) {
        return Err(Error(StatusCode::SERVICE_UNAVAILABLE, "not_ready"));
    }
    Ok(Json(result))
}

async fn events(
    State(mut app): State<App>,
    params: Result<Query<Events>, QueryRejection>,
) -> Reply {
    let p = params.map_err(|_| INVALID)?.0;
    let timeout = p.timeout_seconds.unwrap_or(20);
    let include_sent = p.include_sent.unwrap_or(false);
    let (_, limit, _) = page(None, p.limit, None)?;
    if timeout > 30 || p.cursor.is_some_and(|n| n < 0) {
        return Err(INVALID);
    }
    let offline = || Error(StatusCode::SERVICE_UNAVAILABLE, "not_ready");
    let link = app.link.borrow_and_update().clone();
    if link.sender.is_none() {
        return Err(offline());
    }
    // Never hold the archive lock while waiting. Bound storage delays independently
    // so a busy import returns a retryable failure instead of losing the cursor.
    let duration = Duration::from_secs(timeout.into());
    let wait = poll_events(
        &app.db,
        &link,
        p.cursor,
        p.chat,
        include_sent,
        limit,
        duration,
    );
    tokio::select! {
        biased;
        _ = app.link.changed() => Err(offline()),
        _ = tokio::time::sleep(duration + Duration::from_secs(5)) =>
            Err(Error(StatusCode::SERVICE_UNAVAILABLE, "archive_busy")),
        result = wait => if app.link.has_changed().unwrap_or(true) { Err(offline()) } else { result },
    }
}

async fn poll_events(
    db: &Store,
    link: &Link,
    cursor: Option<i64>,
    chat: Option<String>,
    include_sent: bool,
    limit: u32,
    duration: Duration,
) -> Reply {
    let deadline = tokio::time::Instant::now() + duration;
    // Subscribe before reading the high-water mark so arrivals cannot fall in a gap.
    let mut arrivals = db.subscribe();
    let current = db.run(|db| db.cursor()).await?;
    let mut after = cursor.unwrap_or(current);
    if after > current {
        return Err(Error(StatusCode::CONFLICT, "cursor_ahead"));
    }
    // Take the baseline before any remote lookup to include messages that arrive during it.
    let chat = read_chat(db, link, chat.as_deref()).await?;
    loop {
        let filter = chat.clone();
        let batch = db
            .run(move |db| {
                if filter.hidden(db)? {
                    return Ok(json!({"messages":[],"cursor":db.cursor()?,"has_more":false}));
                }
                db.events(after, filter.target.as_deref(), include_sent, limit)
            })
            .await?;
        if batch["messages"].as_array().is_some_and(|m| !m.is_empty())
            || tokio::time::Instant::now() >= deadline
        {
            return Ok(Json(batch));
        }
        after = batch["cursor"].as_i64().ok_or(INVALID)?;
        tokio::select! {
            _ = tokio::time::sleep_until(deadline) => return Ok(Json(batch)),
            _ = arrivals.changed() => (),
        }
    }
}

async fn send(State(app): State<App>, input: Result<Json<SendText>, JsonRejection>) -> Reply {
    let input = input.map_err(|_| INVALID)?.0;
    let chat = normalize(&input.chat)?;
    if input.text.trim().is_empty()
        || input.text.len() > 16384
        || input.text.contains('\0')
        || !(1..=128).contains(&input.request_id.len())
        || !input
            .request_id
            .bytes()
            .all(|c| c.is_ascii_alphanumeric() || b"._-".contains(&c))
    {
        return Err(INVALID);
    }
    let guard = app.sends.try_lock_owned().map_err(|_| BUSY)?;
    let link = app.link.borrow().clone();
    let key = input.request_id;
    let phone = !input.chat.contains('@');
    let hash = hex::encode(digest::digest(
        &digest::SHA256,
        json!([chat, input.text]).to_string().as_bytes(),
    ));
    // Keep the reservation and network operation alive after a caller disconnects.
    tokio::spawn(async move {
        let _guard = guard;
        let request = key.clone();
        let fingerprint = hash.clone();
        if let Some(previous) = app
            .db
            .run(move |db| db.lookup(&request, &fingerprint))
            .await?
        {
            return Ok(Json(
                previous.ok_or(Error(StatusCode::CONFLICT, "request_id_conflict"))?,
            ));
        }
        let sender = link
            .sender
            .ok_or(Error(StatusCode::SERVICE_UNAVAILABLE, "offline"))?;
        let unavailable = || Error(StatusCode::BAD_GATEWAY, "destination_unavailable");
        let (target, pair) =
            tokio::time::timeout(Duration::from_secs(10), sender.resolve(chat.clone(), phone))
                .await
                .map_err(|_| unavailable())?
                .map_err(|_| unavailable())?;
        let message = Message {
            chat: target,
            id: sender.next_id(),
            from_me: true,
            sender: link.me,
            timestamp: now(),
            kind: "text".into(),
            text: Some(input.text),
        };
        let snapshot = message.clone();
        let current = app.link.clone();
        let allowed = app
            .db
            .run(move |db| {
                if current.borrow().sender.is_none() {
                    return Ok(false);
                }
                let tx = db.conn.unchecked_transaction()?;
                if let Some((lid, pn)) = pair {
                    db.alias(&lid, &pn)?;
                }
                let ok = db.reserve(&key, &hash, &chat, &snapshot)?;
                tx.commit()?;
                Ok(ok)
            })
            .await?;
        if !allowed {
            return Err(Error(StatusCode::FORBIDDEN, "chat_unavailable"));
        }
        let submitted = matches!(
            tokio::time::timeout(Duration::from_secs(35), sender.send_text(&message)).await,
            Ok(Ok(()))
        );
        let id = message.id.clone();
        let status = app
            .db
            .run(move |db| db.submitted(&id, submitted))
            .await
            .unwrap_or_else(|_| "unknown".into());
        Ok(Json(
            json!({"id":message.id,"chat":message.chat,"status":status,"replayed":false}),
        ))
    })
    .await
    .map_err(|_| Error(StatusCode::INTERNAL_SERVER_ERROR, "send_interrupted"))?
}
