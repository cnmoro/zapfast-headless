use std::{
    collections::HashMap,
    sync::{Arc, Weak},
    time::Duration,
};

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
use tokio::sync::{Mutex, RwLock, watch};

use crate::{
    store::{Message, Store, now},
    whatsapp::{Link, valid_chat},
};

type Reservations = Arc<Mutex<HashMap<String, Weak<Mutex<()>>>>>;

#[derive(Clone)]
struct App {
    reservations: Reservations,
    db: Store,
    link: watch::Receiver<Link>,
    sends: Arc<RwLock<()>>,
}

#[derive(Serialize, Deserialize, schemars::JsonSchema)]
#[serde(deny_unknown_fields)]
pub struct Chats {
    /// Optional part of a chat name or JID.
    pub q: Option<String>,
    /// Optional positive page size. Omit for all matches.
    pub limit: Option<i64>,
    pub offset: Option<i64>,
}

#[derive(Serialize, Deserialize, schemars::JsonSchema)]
#[serde(deny_unknown_fields)]
pub struct Messages {
    /// Chat JID from list_chats or international phone. Omit only for cross-chat search.
    pub chat: Option<String>,
    /// Text to search. Required if chat is omitted.
    pub q: Option<String>,
    /// Optional positive page size. Omit for all matches.
    pub limit: Option<i64>,
    pub offset: Option<i64>,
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
    /// Omit to wait indefinitely until a message arrives or you cancel. Zero skips waiting for new events. A phone lookup can still require a network request.
    pub timeout_seconds: Option<u64>,
    /// Optional positive page size. Omit for all matches.
    pub limit: Option<i64>,
}

#[derive(Serialize, Deserialize, schemars::JsonSchema)]
#[serde(deny_unknown_fields)]
pub struct GetImage {
    /// Chat JID returned by list_messages or wait_for_messages.
    pub chat: String,
    /// WhatsApp message id, copied exactly from the message.
    pub id: String,
    /// Optional sender JID to disambiguate group messages.
    pub sender: Option<String>,
    /// Optional direction from the message.
    pub from_me: Option<bool>,
}

#[derive(Serialize, Deserialize, schemars::JsonSchema)]
#[serde(deny_unknown_fields)]
pub struct SendText {
    /// Destination JID from list_chats or international phone with country code.
    pub chat: String,
    /// Plain text.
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
type Reply = Result<Json<Value>, Error>;

pub fn router(
    db: Store,
    link: watch::Receiver<Link>,
    token: String,
    sends: Arc<RwLock<()>>,
) -> Router {
    Router::new()
        .route("/v1/openapi.json", get(openapi))
        .route("/v1/status", get(status))
        .route("/v1/qr", get(qr))
        .route("/v1/chats", get(chats))
        .route("/v1/events", get(events))
        .route("/v1/images", get(image))
        .route("/v1/sends", get(send_status))
        .route("/v1/messages", get(messages).post(send))
        .layer(DefaultBodyLimit::disable())
        .layer(middleware::from_fn_with_state(
            Arc::new(format!("Bearer {token}")),
            auth,
        ))
        .with_state(App {
            db,
            link,
            sends,
            reservations: Default::default(),
        })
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

async fn openapi() -> impl IntoResponse {
    (
        [(header::CONTENT_TYPE, "application/json")],
        include_str!("../openapi.json"),
    )
}

async fn status(State(app): State<App>) -> Reply {
    let (queue, cursor) = app.db.run(|db| Ok((db.counts()?, db.cursor()?))).await?;
    let link = app.link.borrow();
    Ok(Json(
        json!({"state":link.state,"me":link.me,"qr_available":link.current_qr().is_some(),
               "send_enabled":true,"openapi":"/v1/openapi.json",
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
    limit: Option<i64>,
    offset: Option<i64>,
) -> Result<(String, i64, i64), Error> {
    let q = q.unwrap_or_default().trim().to_owned();
    if limit.is_some_and(|size| size <= 0) || offset.is_some_and(|v| v < 0) || q.contains('\0') {
        return Err(INVALID);
    }
    Ok((q, limit.unwrap_or(-1), offset.unwrap_or_default()))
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
    let (target, pair) = sender
        .resolve(typed.clone(), true)
        .await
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
    cache.retain(|_, (time, _)| time.elapsed() < TTL);
    cache.insert(typed.clone(), (std::time::Instant::now(), target.clone()));
    Ok(ReadFilter {
        target: Some(target),
        typed: Some(typed),
    })
}

// Include the retrieval step in the result itself. An agent may only see
// this page, without the MCP tool descriptions from the initial handshake.
fn message_page(mut page: Value) -> Json<Value> {
    if page["messages"]
        .as_array()
        .is_some_and(|rows| rows.iter().any(|m| m["image"].is_object()))
    {
        page["image_access"] = json!({
            "http": "GET /v1/images",
            "mcp": "To view a requested image, call get_image with that message's image.arguments. The image is returned separately as native image content.",
            "codex": "In the next functions.exec call, copy the selected message's image.arguments JSON into tools.mcp__zapfast__get_image and render the returned image block with image(result.content[0])."
        });
    }
    Json(page)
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
    Ok(message_page(result))
}

async fn image(
    State(mut app): State<App>,
    params: Result<Query<GetImage>, QueryRejection>,
) -> Result<Response, Error> {
    let query = Arc::new(params.map_err(|_| INVALID)?.0);
    if query.id.is_empty()
        || query.id.contains('\0')
        || query.sender.as_deref().is_some_and(|jid| !valid_chat(jid))
    {
        return Err(INVALID);
    }
    let unavailable = || Error(StatusCode::NOT_FOUND, "image_unavailable");
    let offline = || Error(StatusCode::SERVICE_UNAVAILABLE, "not_ready");
    let link = app.link.borrow_and_update().clone();
    let source = link
        .media
        .clone()
        .filter(|_| link.sender.is_some())
        .ok_or_else(offline)?;
    let filter = read_chat(&app.db, &link, Some(&query.chat)).await?;
    let lookup = move |db: &crate::store::Database, with_data| {
        if filter.hidden(db)? {
            return Ok(None);
        }
        db.image(
            filter.target.as_deref().unwrap_or_default(),
            &query.id,
            query.from_me,
            query.sender.as_deref(),
            with_data,
        )
    };
    let initial = lookup.clone();
    let stored = app
        .db
        .run(move |db| initial(db, true))
        .await?
        .ok_or_else(unavailable)?;
    if app.link.has_changed().unwrap_or(true) {
        return Err(offline());
    }
    if !matches!(
        stored.message.kind.as_str(),
        "image" | "sticker" | "document"
    ) {
        return Err(unavailable());
    }
    let Some(reference) = stored.reference else {
        if stored.message.kind == "document" {
            return Err(unavailable());
        }
        source
            .recover_image(&stored.message)
            .await
            .map_err(|_| Error(StatusCode::BAD_GATEWAY, "image_recovery_failed"))?;
        return Ok((StatusCode::ACCEPTED,Json(json!({
            "error":"image_sync_pending",
            "hint":"Requested this image from your linked phone. Retry get_image after it syncs."
        }))).into_response());
    };
    let cached = stored.data.is_some();
    let bytes = match stored.data {
        Some(bytes) => bytes,
        None => source
            .download_image(&reference, &stored.message)
            .await
            .map_err(|_| Error(StatusCode::BAD_GATEWAY, "image_download_failed"))?,
    };
    let mime = reference
        .mime(&bytes)
        .ok_or(Error(StatusCode::UNSUPPORTED_MEDIA_TYPE, "invalid_image"))?;
    // An image may have been locked, deleted or replaced during the network round trip.
    let bytes = app
        .db
        .run(move |db| {
            let Some(current) = lookup(db, false)? else {
                return Ok(None);
            };
            if current.reference.as_ref() != Some(&reference) {
                return Ok(None);
            }
            if !cached {
                db.cache_image(&current, &bytes)?;
            }
            Ok(Some(bytes))
        })
        .await?
        .ok_or_else(unavailable)?;
    if app.link.has_changed().unwrap_or(true) {
        return Err(offline());
    }
    Ok((
        [
            (header::CONTENT_TYPE, mime),
            (header::X_CONTENT_TYPE_OPTIONS, "nosniff"),
        ],
        bytes,
    )
        .into_response())
}

async fn events(
    State(mut app): State<App>,
    params: Result<Query<Events>, QueryRejection>,
) -> Reply {
    let p = params.map_err(|_| INVALID)?.0;
    let include_sent = p.include_sent.unwrap_or(false);
    let (_, limit, _) = page(None, p.limit, None)?;
    if p.cursor.is_some_and(|n| n < 0) {
        return Err(INVALID);
    }
    let offline = || Error(StatusCode::SERVICE_UNAVAILABLE, "not_ready");
    let link = app.link.borrow_and_update().clone();
    if link.sender.is_none() {
        return Err(offline());
    }
    // No implicit deadline. Recheck session state before returning any private data.
    let deadline = p
        .timeout_seconds
        .and_then(|s| tokio::time::Instant::now().checked_add(Duration::from_secs(s)));
    let wait = poll_events(
        &app.db,
        &link,
        p.cursor,
        p.chat,
        include_sent,
        limit,
        deadline,
    );
    tokio::select! {
        biased;
        _ = app.link.changed() => Err(offline()),
        result = wait => if app.link.has_changed().unwrap_or(true) { Err(offline()) } else { result },
    }
}

async fn poll_events(
    db: &Store,
    link: &Link,
    cursor: Option<i64>,
    chat: Option<String>,
    include_sent: bool,
    limit: i64,
    deadline: Option<tokio::time::Instant>,
) -> Reply {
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
            || deadline.is_some_and(|end| tokio::time::Instant::now() >= end)
        {
            return Ok(message_page(batch));
        }
        after = batch["cursor"].as_i64().ok_or(INVALID)?;
        if let Some(end) = deadline {
            if tokio::time::timeout_at(end, arrivals.changed())
                .await
                .is_err()
            {
                return Ok(Json(batch));
            }
        } else {
            let _ = arrivals.changed().await;
        }
    }
}

#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
struct SendStatus {
    request_id: String,
}

async fn send_status(
    State(app): State<App>,
    params: Result<Query<SendStatus>, QueryRejection>,
) -> Reply {
    let key = params.map_err(|_| INVALID)?.0.request_id;
    if key.trim().is_empty() || key.contains('\0') {
        return Err(INVALID);
    }
    // The reservation survives disconnects. Looking it up never queues a send.
    app.db
        .run(move |db| db.send_status(&key))
        .await?
        .map(Json)
        .ok_or(Error(StatusCode::NOT_FOUND, "send_not_found"))
}

async fn send(State(mut app): State<App>, input: Result<Json<SendText>, JsonRejection>) -> Reply {
    let input = input.map_err(|_| INVALID)?.0;
    let chat = normalize(&input.chat)?;
    if input.text.trim().is_empty()
        || input.text.contains('\0')
        || input.request_id.trim().is_empty()
        || input.request_id.contains('\0')
    {
        return Err(INVALID);
    }
    // Shared guards let independent sends proceed together. Shutdown takes the writer.
    let guard = app.sends.read_owned().await;
    let link = app.link.borrow_and_update().clone();
    let key = input.request_id;
    // Only requests sharing an idempotency key wait for one another. Separate
    // sends can resolve concurrently without competing for a global send slot.
    let pending = {
        let mut keys = app.reservations.lock().await;
        keys.retain(|_, gate| gate.strong_count() > 0);
        let gate = keys.entry(key.clone()).or_default();
        gate.upgrade().unwrap_or_else(|| {
            let lock = Arc::new(Mutex::new(()));
            *gate = Arc::downgrade(&lock);
            lock
        })
    };
    let reservation = pending.lock_owned().await;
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
        let (target, pair) = sender
            .resolve(chat.clone(), phone)
            .await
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
                if current.has_changed().unwrap_or(true) {
                    return Ok(None);
                }
                let tx = db.conn.unchecked_transaction()?;
                if let Some((lid, pn)) = pair {
                    db.alias(&lid, &pn)?;
                }
                let ok = db.reserve(&key, &hash, &chat, &snapshot)?;
                tx.commit()?;
                Ok(Some(ok))
            })
            .await?
            .ok_or(Error(StatusCode::SERVICE_UNAVAILABLE, "connection_changed"))?;
        drop(reservation);
        if !allowed {
            return Err(Error(StatusCode::FORBIDDEN, "chat_unavailable"));
        }
        let submitted = sender.send_text(&message).await.is_ok();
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
