//! One linked device per daemon. The UI-specific Worker stays in the desktop app.
use std::{
    path::Path,
    sync::Arc,
    time::{Duration, Instant, SystemTime},
};

use anyhow::{Context, Result, ensure};
use serde_json::json;
use tokio::sync::{mpsc, watch};
use whatsapp_rust::{
    features::PresencePolicy,
    pair::NATIVE_CAMERA_DEEP_LINK_PREFIX,
    prelude::{Bot, Client, Jid, MessageBuilderExt, SendOptions, wa},
    store::{SqliteDatabase, SqliteDatabaseConfig, SqliteStore},
    types::events::{Event, EventHandler},
    wacore::store::DevicePropsOverride,
};

use crate::{
    ingest::account,
    link_watch,
    store::{Message, Store},
    transport,
};

pub fn valid_chat(chat: &str) -> bool {
    let Some((user, server)) = chat.split_once('@') else {
        return false;
    };
    let digits = |s: &str| !s.is_empty() && s.bytes().all(|b| b.is_ascii_digit());
    match server {
        "s.whatsapp.net" => {
            (6..=15).contains(&user.len()) && !user.starts_with('0') && digits(user)
        }
        "lid" => user.len() <= 20 && digits(user),
        "g.us" => {
            user.len() <= 40
                && (digits(user)
                    || user
                        .split_once('-')
                        .is_some_and(|(a, b)| digits(a) && digits(b)))
        }
        _ => false,
    }
}

#[whatsapp_rust::async_trait]
pub trait Sender: Send + Sync {
    fn next_id(&self) -> String;
    async fn resolve(
        &self,
        chat: String,
        phone: bool,
    ) -> Result<(String, Option<(String, String)>)>;
    async fn send_text(&self, message: &Message) -> Result<()>;
}

#[whatsapp_rust::async_trait]
impl Sender for Client {
    fn next_id(&self) -> String {
        self.generate_message_id().into_string()
    }
    async fn resolve(
        &self,
        chat: String,
        phone: bool,
    ) -> Result<(String, Option<(String, String)>)> {
        let mut jid: Jid = chat.parse()?;
        if phone {
            let results = self
                .contacts()
                .is_on_whatsapp(std::slice::from_ref(&jid))
                .await?;
            let result = results
                .iter()
                .find(|r| r.is_registered)
                .context("unregistered number")?;
            if let Some(number) = [Some(&result.jid), result.pn_jid.as_ref()]
                .into_iter()
                .flatten()
                .find(|j| j.is_pn())
            {
                jid = number.to_non_ad();
            }
        }
        let target = jid.to_non_ad_string();
        ensure!(valid_chat(&target), "invalid destination");
        let mapping = mapping(self, &jid).await?;
        Ok((target, mapping))
    }
    async fn send_text(&self, message: &Message) -> Result<()> {
        ensure!(self.is_socket_connected(), "offline");
        let jid: Jid = message.chat.parse()?;
        ensure!(
            jid.to_non_ad_string() == message.chat,
            "noncanonical destination"
        );
        let text = wa::Message::text(message.text.as_deref().context("missing text")?);
        let options =
            SendOptions::default().with_message_id(whatsapp_rust::MessageId::new(&message.id)?);
        self.send(whatsapp_rust::SendRequest::new(&jid, text).with_options(options))
            .await?;
        Ok(())
    }
}

#[derive(Clone)]
pub struct Link {
    pub state: &'static str,
    pub me: Option<String>,
    pub qr: Option<(Instant, String)>,
    pub sender: Option<Arc<dyn Sender>>,
    pub media: Option<Arc<dyn crate::media::ImageSource>>,
    // Shared only by clones of the current connection. Never use this cache for sends.
    pub read_numbers: Arc<tokio::sync::Mutex<std::collections::HashMap<String, (Instant, String)>>>,
}

impl Link {
    pub fn new(state: &'static str) -> Self {
        Self {
            state,
            me: None,
            qr: None,
            sender: None,
            media: None,
            read_numbers: Default::default(),
        }
    }
    pub fn current_qr(&self) -> Option<&str> {
        let (until, code) = self.qr.as_ref()?;
        (Instant::now() < *until).then_some(code)
    }
}

pub(crate) async fn mapping(client: &Client, jid: &Jid) -> Result<Option<(String, String)>> {
    Ok(client.get_lid_pn_entry(jid).await?.map(|pair| {
        (
            format!("{}@lid", pair.lid),
            format!("{}@s.whatsapp.net", pair.phone_number),
        )
    }))
}

pub async fn device(path: &Path) -> Result<SqliteStore> {
    use diesel::connection::SimpleConnection;
    let key = crate::config::db_key(&path.with_file_name("session.key"))?;
    let settings = SqliteDatabaseConfig::default().with_connection_init(move |conn| {
        conn.batch_execute(&format!(
            "PRAGMA key=\"x'{key}'\"; PRAGMA temp_store=MEMORY; SELECT count(*) FROM sqlite_master;"
        ))?;
        Ok(())
    });
    Ok(
        SqliteDatabase::open(path.to_str().context("invalid session path")?, settings)
            .await?
            .store(1),
    )
}

enum Update {
    Protocol(Arc<Event>),
    Privacy(u64),
}

struct Events(mpsc::UnboundedSender<Update>);
impl EventHandler for Events {
    fn handle_event(&self, event: Arc<Event>) {
        match &*event {
            Event::Messages(batch) if batch.hook_committed => return,
            Event::ServerAck(ack) if ack.class.as_deref() != Some("message") => return,
            Event::Messages(_)
            | Event::PairingQrCode(_)
            | Event::PairingQrCodesExhausted(_)
            | Event::PairSuccess(_)
            | Event::PairError(_)
            | Event::Connected(_)
            | Event::Disconnected(_)
            | Event::LoggedOut(_)
            | Event::LockChatUpdate(_)
            | Event::StreamReplaced(_)
            | Event::ClientOutdated(_)
            | Event::TemporaryBan(_)
            | Event::ConnectFailure(_)
            | Event::ServerAck(_)
            | Event::GroupUpdate(_)
            | Event::DeleteMessageForMeUpdate(_)
            | Event::DeleteChatUpdate(_)
            | Event::ClearChatUpdate(_) => (),
            _ => return,
        }
        let _ = self.0.send(Update::Protocol(event));
    }
}

async fn publish(tx: &watch::Sender<Link>, store: &Store, next: Link) -> Result<()> {
    let state = next.state;
    let previous = tx.send_replace(next);
    if previous.state != state {
        store
            .run(move |db| db.event("session.status", None, json!({"state":state})))
            .await?;
    }
    Ok(())
}

// A local projection can lag session.db after a crash. Request a fresh lock snapshot and
// put the completion marker on the same FIFO as its LockChatUpdate callbacks.
async fn recover(client: Arc<Client>, events: mpsc::UnboundedSender<Update>, generation: u64) {
    use whatsapp_rust::{AppStateResyncMode, WAPatchName};
    let required = [
        WAPatchName::Regular,
        WAPatchName::RegularLow,
        WAPatchName::RegularHigh,
    ];
    let mut delay = 5;
    loop {
        let result = client
            .resync_app_state(required, AppStateResyncMode::Snapshot)
            .await;
        if result.is_ok_and(|r| required.iter().all(|name| r.synced.contains(name))) {
            let _ = events.send(Update::Privacy(generation));
            return;
        }
        eprintln!("waiting for WhatsApp chat privacy settings");
        tokio::time::sleep(Duration::from_secs(delay)).await;
        delay = (delay * 2).min(300);
    }
}

// Sync ranges may be seconds or milliseconds. A deletion only covers what
// the device had seen, even when it performed the action much later.
pub fn removal_point(last: Option<i64>, action: i64) -> i64 {
    match last {
        Some(time) if time > 100_000_000_000 => time / 1000,
        Some(time) if time > 0 => time,
        _ => action,
    }
}

async fn change(store: &Store, client: &Client, event: Arc<Event>) -> Result<()> {
    use whatsapp_rust::wacore::stanza::groups::GroupNotificationAction;
    let jid = match &*event {
        Event::LockChatUpdate(e) => Some(&e.jid),
        Event::ServerAck(e) => e.from.as_ref(),
        Event::DeleteMessageForMeUpdate(e) => Some(&e.chat_jid),
        Event::DeleteChatUpdate(e) => Some(&e.jid),
        Event::ClearChatUpdate(e) => Some(&e.jid),
        Event::GroupUpdate(e)
            if matches!(&*e.action, GroupNotificationAction::Ephemeral { .. }) =>
        {
            Some(&e.group_jid)
        }
        Event::Messages(batch) => return store.received(client, &batch.messages).await,
        _ => return Ok(()),
    };
    let owner = account(client)?;
    let alias = match jid {
        Some(value) => mapping(client, value).await?,
        None => None,
    };
    let chat = jid.map(|j| j.to_user_jid().to_non_ad_string());
    let participant_alias = if let Event::DeleteMessageForMeUpdate(e) = &*event
        && let Some(sender) = &e.participant_jid
    {
        mapping(client, sender).await?
    } else {
        None
    };
    store
        .run(move |db| {
            let tx = db.conn.unchecked_transaction()?;
            db.bind(&owner)?;
            if let Some((lid, phone)) = alias {
                db.alias(&lid, &phone)?;
            }
            if let Some((lid, phone)) = participant_alias {
                db.alias(&lid, &phone)?;
            }
            if let Event::ServerAck(ack) = &*event {
                db.ack(
                    &ack.id,
                    chat.as_deref(),
                    ack.error.is_none(),
                    ack.timestamp.map(|t| t.as_secs()),
                )?;
            } else if let Some(chat) = chat {
                match &*event {
                    Event::LockChatUpdate(e) => db.set_lock(
                        &chat,
                        e.action.locked.unwrap_or(false),
                        e.timestamp.as_millis(),
                    )?,
                    Event::DeleteMessageForMeUpdate(e) => {
                        let participant = e
                            .participant_jid
                            .as_ref()
                            .map(|p| p.to_user_jid().to_non_ad_string());
                        db.delete_message(&chat, &e.message_id, e.from_me, participant.as_deref())?
                    }
                    Event::DeleteChatUpdate(e) => db.clear(
                        &chat,
                        removal_point(
                            e.action
                                .message_range
                                .as_option()
                                .and_then(|r| r.last_message_timestamp),
                            e.timestamp.as_secs(),
                        ),
                    )?,
                    Event::ClearChatUpdate(e) => db.clear(
                        &chat,
                        removal_point(
                            e.action
                                .message_range
                                .as_option()
                                .and_then(|r| r.last_message_timestamp),
                            e.timestamp.as_secs(),
                        ),
                    )?,
                    Event::GroupUpdate(e) => {
                        if let GroupNotificationAction::Ephemeral { expiration, .. } = &*e.action {
                            db.timer(&chat, *expiration > 0, e.timestamp.as_secs())?;
                        }
                    }
                    _ => (),
                }
            }
            tx.commit()?;
            Ok(())
        })
        .await
}

struct Connection {
    client: Arc<Client>,
    store: Store,
    link: watch::Sender<Link>,
    send: mpsc::UnboundedSender<Update>,
    events: mpsc::UnboundedReceiver<Update>,
    recovery: Option<tokio::task::JoinHandle<()>>,
    generation: u64,
}

impl Connection {
    fn invalidate(&mut self) {
        self.generation += 1;
        if let Some(task) = self.recovery.take() {
            task.abort();
        }
    }

    async fn listen(
        &mut self,
        handle: &mut whatsapp_rust::prelude::BotHandle,
        stop: &mut watch::Receiver<bool>,
    ) -> Result<&'static str> {
        let mut monitor = link_watch::LinkWatch::default();
        let mut ticks = tokio::time::interval(link_watch::CHECK_INTERVAL);
        loop {
            if *stop.borrow() {
                return Ok("stopping");
            }
            let update = tokio::select! {
                biased;
                _=stop.changed()=>return Ok("stopping"),
                Some(update)=self.events.recv()=>update,
                _=&mut *handle=>return Ok("ended"),
                _=ticks.tick()=>{
                    let frames=self.link.borrow().sender.is_some().then(||self.client.stats().frames_received);
                    if monitor.check(Instant::now(),SystemTime::now(),frames,self.client.is_socket_connected())!=link_watch::Verdict::Healthy {
                        self.invalidate();
                        publish(&self.link,&self.store,Link::new("connecting")).await?;
                        let client=self.client.clone();
                        tokio::spawn(async move {client.reconnect_immediately().await;});
                    }
                    continue;
                }
            };
            let next = match update {
                Update::Privacy(generation) => {
                    if generation != self.generation || !self.client.is_socket_connected() {
                        continue;
                    }
                    let mut ready = Link::new("connected");
                    ready.me = Some(account(&self.client)?);
                    ready.sender = Some(self.client.clone());
                    ready.media = Some(self.client.clone());
                    ready
                }
                Update::Protocol(event) => match &*event {
                    Event::PairingQrCode(qr) => {
                        let mut link = Link::new("pairing");
                        link.qr = Some((
                            Instant::now() + qr.timeout,
                            format!("{NATIVE_CAMERA_DEEP_LINK_PREFIX}{}", qr.code),
                        ));
                        link
                    }
                    Event::PairingQrCodesExhausted(_) => return Ok("refresh"),
                    Event::PairSuccess(_) => Link::new("connecting"),
                    Event::Connected(_) => {
                        self.invalidate();
                        let owner = account(&self.client)?;
                        self.store.run(move |db| db.bind(&owner)).await?;
                        self.recovery = Some(tokio::spawn(recover(
                            self.client.clone(),
                            self.send.clone(),
                            self.generation,
                        )));
                        Link::new("syncing")
                    }
                    Event::ConnectFailure(_) | Event::Disconnected(_) => {
                        self.invalidate();
                        Link::new("disconnected")
                    }
                    Event::LoggedOut(_) => return Ok("logged_out"),
                    Event::TemporaryBan(_) => return Ok("temporarily_banned"),
                    Event::StreamReplaced(_) => return Ok("replaced"),
                    Event::ClientOutdated(_) => return Ok("outdated"),
                    Event::PairError(_) => return Ok("pairing_failed"),
                    _ => {
                        change(&self.store, &self.client, event).await?;
                        continue;
                    }
                },
            };
            publish(&self.link, &self.store, next).await?;
        }
    }
}

pub async fn run(
    path: &Path,
    store: Store,
    tx: watch::Sender<Link>,
    mut stop: watch::Receiver<bool>,
) -> Result<()> {
    loop {
        publish(&tx, &store, Link::new("connecting")).await?;
        let (send, events) = mpsc::unbounded_channel();
        let bot = Bot::builder()
            .with_backend(device(path).await?)
            .with_presence_policy(PresencePolicy::Manual)
            .with_transport_factory(transport::HappyEyeballsTransportFactory::new())
            .with_device_props(
                DevicePropsOverride::new()
                    .with_os("ZapFast Headless".to_owned())
                    .with_platform_type(wa::device_props::PlatformType::DESKTOP),
            )
            .with_inbound_durability_hook(store.clone())
            .with_history_sync_capture_hook(store.clone())
            .with_event_handler(Events(send.clone()))
            .build()
            .await?;
        // Manual presence never announces "available", so the SDK would otherwise
        // acknowledge messages as inactive. Send normal delivery receipts from
        // the first offline batch onward, without marking anything as read.
        bot.client().set_force_active_delivery_receipts(true);
        let mut handle = bot.spawn();
        let mut conn = Connection {
            client: handle.client(),
            store: store.clone(),
            link: tx.clone(),
            send,
            events,
            recovery: None,
            generation: 0,
        };
        let outcome = conn.listen(&mut handle, &mut stop).await;
        conn.invalidate();
        let release = conn.client.store_release();
        let state = outcome.as_ref().copied().unwrap_or("failed");
        tx.send_replace(Link::new(state));
        drop(conn);
        if state != "ended" {
            let report = tokio::time::timeout(Duration::from_secs(22), handle.shutdown()).await?;
            ensure!(report.shutdown.is_clean(), "device shutdown failed");
        } else {
            drop(handle);
        }
        tokio::time::timeout(Duration::from_secs(8), release.wait()).await?;
        if outcome? != "refresh" || *stop.borrow() {
            store
                .run(move |db| db.event("session.status", None, json!({"state":state})))
                .await?;
            return Ok(());
        }
    }
}
