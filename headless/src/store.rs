//! One encrypted archive and webhook outbox per linked account. No desktop DB access.
use crate::{config, whatsapp::valid_chat};
use anyhow::{Result, ensure};
use rusqlite::{Connection, OptionalExtension, params};
use serde::{Deserialize, Serialize};
use serde_json::{Value, json};
use std::{
    path::Path,
    sync::{Arc, Mutex},
    time::{SystemTime, UNIX_EPOCH},
};
use tokio::sync::watch;

pub fn now() -> i64 {
    SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .unwrap_or_default()
        .as_secs() as i64
}

#[derive(Debug, Serialize, Deserialize, Clone)]
pub struct Message {
    pub chat: String,
    pub id: String,
    pub sender: Option<String>,
    pub from_me: bool,
    pub timestamp: i64,
    pub kind: String,
    pub text: Option<String>,
}

#[derive(PartialEq)]
pub enum Origin {
    History,
    Live,
    Recovery,
}

// Use the same public fields in history, live reads and signed webhooks.
// Older photos and stickers can request missing metadata from the phone.
fn public_message(mut message: Value, has_image_ref: bool, arrival: i64) -> Value {
    if arrival > 0 {
        message["event_cursor"] = json!(arrival);
    }
    if has_image_ref || matches!(message["kind"].as_str(), Some("image" | "sticker")) {
        let mut arguments = json!({
            "chat": message["chat"], "id": message["id"], "from_me": message["from_me"],
        });
        if let Some(sender) = message["sender"].as_str().filter(|s| valid_chat(s)) {
            arguments["sender"] = json!(sender);
        }
        message["image"] = json!({
            "method":"GET", "endpoint":"/v1/images", "tool":"get_image", "arguments":arguments
        });
    }
    message
}

#[derive(Clone)]
pub struct Store {
    db: Arc<Mutex<Database>>,
    arrivals: watch::Receiver<()>,
}
pub struct Database {
    pub conn: Connection,
    destination: Option<String>,
    arrivals: watch::Sender<()>,
}

impl Store {
    pub fn open(dir: &Path, destination: Option<String>) -> Result<Self> {
        let key = config::db_key(&dir.join("archive.key"))?;
        let conn = Connection::open(dir.join("headless.db"))?;
        conn.pragma_update(None, "key", format!("x'{key}'"))?;
        let cipher: String = conn.query_row("PRAGMA cipher_version", [], |r| r.get(0))?;
        ensure!(!cipher.is_empty(), "SQLCipher required");
        let version: i32 = conn.pragma_query_value(None, "user_version", |r| r.get(0))?;
        ensure!(matches!(version, 0..=3), "unsupported database version");
        conn.execute_batch(
            "PRAGMA temp_store=MEMORY; PRAGMA journal_mode=WAL; PRAGMA synchronous=FULL;",
        )?;
        let tx = conn.unchecked_transaction()?;
        // v1 initialization wasn't atomic. A partially created v1 file can still report v0.
        if version < 2
            && tx.query_row(
                "SELECT EXISTS(SELECT 1 FROM pragma_table_info('messages') WHERE name='live')",
                [],
                |r| r.get::<_, bool>(0),
            )?
        {
            tx.execute_batch(
                "ALTER TABLE messages RENAME COLUMN live TO arrival;
                              UPDATE messages SET arrival=rowid WHERE arrival>0;",
            )?;
        }
        if version < 3
            && tx.query_row(
                "SELECT EXISTS(SELECT 1 FROM sqlite_master WHERE type='table' AND name='messages')",
                [],
                |row| row.get::<_, bool>(0),
            )?
        {
            tx.execute_batch(
                "ALTER TABLE messages ADD COLUMN image_ref BLOB;
                 ALTER TABLE messages ADD COLUMN image_data BLOB;",
            )?;
        }
        tx.execute_batch(include_str!("schema.sql"))?;
        tx.commit()?;
        let (sender, arrivals) = watch::channel(());
        Ok(Self {
            db: Arc::new(Mutex::new(Database {
                conn,
                destination,
                arrivals: sender,
            })),
            arrivals,
        })
    }

    pub fn subscribe(&self) -> watch::Receiver<()> {
        let mut rx = self.arrivals.clone();
        rx.mark_unchanged();
        rx
    }

    pub async fn run<T: Send + 'static>(
        &self,
        work: impl FnOnce(&mut Database) -> Result<T> + Send + 'static,
    ) -> Result<T> {
        let db = self.db.clone();
        tokio::task::spawn_blocking(move || {
            let mut guard = db
                .lock()
                .map_err(|_| anyhow::anyhow!("archive unavailable"))?;
            work(&mut guard)
        })
        .await?
    }
}

impl Database {
    pub fn bind(&self, account: &str) -> Result<()> {
        ensure!(!account.is_empty(), "missing account");
        self.conn
            .execute("INSERT OR IGNORE INTO owner VALUES (1,?)", [account])?;
        let owner: String = self
            .conn
            .query_row("SELECT jid FROM owner WHERE id=1", [], |row| row.get(0))?;
        ensure!(account == owner, "account mismatch");
        Ok(())
    }

    pub fn canonical(&self, chat: &str) -> Result<String> {
        if chat.ends_with("@lid") {
            let pn: Option<String> = self
                .conn
                .query_row("SELECT phone FROM aliases WHERE lid=?", [chat], |r| {
                    r.get(0)
                })
                .optional()?;
            if let Some(pn) = pn {
                return Ok(pn);
            }
        }
        Ok(chat.to_owned())
    }

    /// Fold earlier rows under the phone JID once WhatsApp discloses the pairing.
    /// Call this inside a transaction. Never infer an identity from its digits alone.
    pub fn alias(&self, a: &str, b: &str) -> Result<()> {
        let (lid, phone) = if a.ends_with("@lid") { (a, b) } else { (b, a) };
        if !(lid.ends_with("@lid")
            && phone.ends_with("@s.whatsapp.net")
            && valid_chat(lid)
            && valid_chat(phone))
        {
            return Ok(());
        }
        let pair = params![lid, phone];
        if self
            .conn
            .execute("INSERT OR IGNORE INTO aliases VALUES (?1,?2)", pair)?
            == 0
        {
            // Recycled numbers and changes of LID are possible. Keep ambiguous
            // identities private without aborting an unrelated history batch.
            let existing = self.canonical(lid)?;
            if existing != phone {
                for id in [&existing, phone] {
                    self.conn.execute(
                        "INSERT INTO chats(id,ambiguous) VALUES (?,1)
                        ON CONFLICT(id) DO UPDATE SET ambiguous=1",
                        [id],
                    )?;
                    self.purge_private(id)?;
                }
            }
            return Ok(());
        }
        self.conn.execute("INSERT INTO chats(id,name,updated,locked,lock_time,temporary,timer_time,ambiguous)
             SELECT ?2,name,updated,locked,lock_time,temporary,timer_time,ambiguous FROM chats WHERE id=?1
             ON CONFLICT(id) DO UPDATE SET name=coalesce(chats.name,excluded.name),
             updated=max(chats.updated,excluded.updated),locked=max(chats.locked,excluded.locked),
             lock_time=max(chats.lock_time,excluded.lock_time),temporary=max(chats.temporary,excluded.temporary),
             timer_time=max(chats.timer_time,excluded.timer_time),ambiguous=max(chats.ambiguous,excluded.ambiguous)",pair)?;
        // Keep the earliest live arrival when the same message is already under both
        // identities. An imported history copy must never hide a live one.
        self.conn.execute(
            "DELETE FROM messages AS pn WHERE pn.chat=?2 AND EXISTS(
             SELECT 1 FROM messages AS lid WHERE lid.chat=?1 AND lid.id=pn.id
             AND lid.author=pn.author AND lid.from_me=pn.from_me AND lid.arrival>0
             AND (pn.arrival=0 OR lid.arrival<pn.arrival))",
            pair,
        )?;
        self.conn.execute(
            "UPDATE OR IGNORE messages SET chat=?2,body=json_set(body,'$.chat',?2) WHERE chat=?1",
            pair,
        )?;
        self.conn
            .execute("DELETE FROM messages WHERE chat=?", [lid])?;
        self.conn
            .execute("UPDATE OR IGNORE removed SET chat=?2 WHERE chat=?1", pair)?;
        self.conn.execute(
            "INSERT INTO cleared SELECT ?2,through FROM cleared WHERE chat=?1
            ON CONFLICT(chat) DO UPDATE SET through=max(cleared.through,excluded.through)",
            pair,
        )?;
        self.conn
            .execute("UPDATE outbox SET chat=?2 WHERE chat=?1", pair)?;
        self.conn.execute("DELETE FROM chats WHERE id=?", [lid])?;
        // Match group tombstones across phone and privacy IDs. Leave the
        // protocol sender in the JSON body exactly as WhatsApp presented it.
        self.conn.execute(
            "DELETE FROM messages AS pn WHERE pn.author=?2 AND EXISTS(
             SELECT 1 FROM messages AS lid WHERE lid.author=?1 AND lid.id=pn.id
             AND lid.chat=pn.chat AND lid.from_me=pn.from_me AND lid.arrival>0
             AND (pn.arrival=0 OR lid.arrival<pn.arrival))",
            pair,
        )?;
        self.conn.execute(
            "UPDATE OR IGNORE messages SET author=?2 WHERE author=?1",
            pair,
        )?;
        self.conn
            .execute("DELETE FROM messages WHERE author=?", [lid])?;
        self.conn.execute(
            "UPDATE OR IGNORE removed SET author=?2 WHERE author=?1",
            pair,
        )?;
        let groups = self
            .conn
            .prepare("SELECT DISTINCT chat FROM removed WHERE author=?")?
            .query_map([phone], |row| row.get::<_, String>(0))?
            .collect::<rusqlite::Result<Vec<_>>>()?;
        for group in groups {
            self.purge_removed(&group)?;
        }
        self.purge_private(phone)?;
        self.purge_removed(phone)
    }

    pub(crate) fn restricted(&self, chat: &str) -> Result<bool> {
        Ok(self.conn.query_row(
            "SELECT EXISTS(SELECT 1 FROM chats WHERE id=? AND (locked OR temporary OR ambiguous))",
            [chat],
            |r| r.get(0),
        )?)
    }

    fn purge_private(&self, chat: &str) -> Result<()> {
        if self.restricted(chat)? {
            self.conn
                .execute("DELETE FROM outbox WHERE chat=?", [chat])?;
        }
        Ok(())
    }

    pub fn set_lock(&self, chat: &str, locked: bool, timestamp: i64) -> Result<()> {
        let chat = self.canonical(chat)?;
        self.conn.execute(
            "INSERT INTO chats(id,locked,lock_time) VALUES (?1,?2,?3)
             ON CONFLICT(id) DO UPDATE SET locked=?2,lock_time=?3 WHERE lock_time<=?3",
            params![chat, locked, timestamp],
        )?;
        self.purge_private(&chat)
    }

    pub fn timer(&self, chat: &str, temporary: bool, timestamp: i64) -> Result<()> {
        let chat = self.canonical(chat)?;
        self.conn.execute(
            "INSERT INTO chats(id,temporary,timer_time) VALUES (?1,?2,?3)
             ON CONFLICT(id) DO UPDATE SET temporary=?2,timer_time=?3 WHERE timer_time<=?3",
            params![chat, temporary, timestamp],
        )?;
        self.purge_private(&chat)
    }

    pub fn chat(&self, id: &str, name: Option<&str>, locked: bool) -> Result<()> {
        let id = self.canonical(id)?;
        self.conn.execute(
            "INSERT INTO chats(id,name,locked) VALUES (?1,?2,?3)
            ON CONFLICT(id) DO UPDATE SET name=coalesce(?2,name),
            locked=CASE WHEN lock_time=0 THEN max(locked,?3) ELSE locked END",
            params![id, name, locked],
        )?;
        if locked {
            self.purge_private(&id)?
        }
        Ok(())
    }

    pub fn delete_message(
        &self,
        chat: &str,
        id: &str,
        from_me: bool,
        sender: Option<&str>,
    ) -> Result<()> {
        let chat = self.canonical(chat)?;
        let author = if from_me || !chat.ends_with("@g.us") {
            ""
        } else {
            sender.unwrap_or("*")
        };
        let author = self.canonical(author)?;
        self.conn.execute(
            "INSERT OR IGNORE INTO removed VALUES (?,?,?,?)",
            params![chat, id, author, from_me],
        )?;
        self.purge_removed(&chat)
    }

    pub fn clear(&self, chat: &str, through: i64) -> Result<()> {
        let chat = self.canonical(chat)?;
        self.conn.execute(
            "INSERT INTO cleared VALUES (?1,?2) ON CONFLICT(chat)
            DO UPDATE SET through=max(through,?2)",
            params![chat, through],
        )?;
        self.purge_removed(&chat)
    }

    fn purge_removed(&self, chat: &str) -> Result<()> {
        self.conn.execute("DELETE FROM messages AS m WHERE chat=?1 AND (EXISTS(
            SELECT 1 FROM removed r WHERE r.chat=?1 AND r.id=m.id AND r.from_me=m.from_me AND r.author IN ('*',m.author))
            OR ts<=(SELECT through FROM cleared WHERE chat=?1))",[chat])?;
        self.conn.execute(
            "DELETE FROM outbox WHERE chat=?1 AND (EXISTS(
            SELECT 1 FROM removed r WHERE r.chat=?1 AND r.id=json_extract(body,'$.data.id')
            AND r.from_me=json_extract(body,'$.data.from_me')
            AND (r.author IN ('*','') OR r.author=json_extract(body,'$.data.sender')
                 OR r.author=(SELECT phone FROM aliases WHERE lid=json_extract(body,'$.data.sender'))))
            OR json_extract(body,'$.data.timestamp')<=(SELECT through FROM cleared WHERE chat=?1))",
            [chat],
        )?;
        self.conn.execute(
            "UPDATE sends SET pending=NULL WHERE json_extract(pending,'$.chat')=?1
            AND (id IN (SELECT id FROM removed WHERE chat=?1 AND from_me)
            OR json_extract(pending,'$.timestamp')<=(SELECT through FROM cleared WHERE chat=?1))",
            [chat],
        )?;
        Ok(())
    }

    // Called inside the same transaction as the message insert or send confirmation.
    pub fn record(&self, message: Message, live: bool) -> Result<()> {
        self.record_media(
            message,
            if live { Origin::Live } else { Origin::History },
            None,
        )
    }

    pub fn record_media(
        &self,
        mut message: Message,
        origin: Origin,
        image: Option<crate::media::ImageRef>,
    ) -> Result<()> {
        let live = origin != Origin::History;
        message.chat = self.canonical(&message.chat)?;
        let author = if message.from_me || !message.chat.ends_with("@g.us") {
            ""
        } else {
            message.sender.as_deref().unwrap_or("")
        };
        let author = self.canonical(author)?;
        if self.restricted(&message.chat)?
            || self.conn.query_row(
                "SELECT EXISTS(SELECT 1 FROM removed WHERE chat=?1 AND id=?2 AND author IN ('*',?4) AND from_me=?5)
                OR EXISTS(SELECT 1 FROM cleared WHERE chat=?1 AND through>=?3)",
                params![message.chat, message.id, message.timestamp,author,message.from_me],
                |r| r.get::<_, bool>(0),
            )?
        {
            return Ok(());
        }
        // A phone recovery or later history sync can fill in an old row without
        // producing a second inbound event. Keys never enter the public JSON.
        let image = image
            .map(|reference| serde_json::to_vec(&reference))
            .transpose()?;
        if (image.is_some() || origin == Origin::Recovery)
            && self.conn.execute(
                "UPDATE messages SET image_ref=coalesce(image_ref,?1)
                 WHERE chat=?2 AND id=?3 AND author=?4 AND from_me=?5
                 AND json_extract(body,'$.kind')=?6 AND (arrival>0 OR ?7)",
                params![
                    image,
                    message.chat,
                    message.id,
                    author,
                    message.from_me,
                    message.kind,
                    origin != Origin::Live
                ],
            )? > 0
        {
            return Ok(());
        }
        self.conn.execute(
            "INSERT INTO chats(id,updated) VALUES (?1,?2)
            ON CONFLICT(id) DO UPDATE SET updated=max(updated,?2)",
            params![message.chat, message.timestamp],
        )?;
        let added = self.conn.execute(
            "INSERT INTO messages(chat,id,from_me,ts,body,arrival,author,image_ref)
            VALUES (?1,?2,?3,?4,?5,CASE WHEN ?6 THEN (SELECT cursor+1 FROM monitor) ELSE 0 END,?7,?8)
            ON CONFLICT(chat,id,author,from_me) DO UPDATE
            SET arrival=excluded.arrival,body=?5,ts=?4,image_ref=excluded.image_ref,
                image_data=CASE WHEN messages.image_ref IS excluded.image_ref THEN messages.image_data END
            WHERE arrival=0 AND ?6",
            params![
                message.chat,
                message.id,
                message.from_me,
                message.timestamp,
                serde_json::to_string(&message)?,
                live,
                author,
                image
            ],
        )?;
        if live && added == 1 {
            let arrival = self.conn.query_row(
                "UPDATE monitor SET cursor=cursor+1 RETURNING cursor",
                [],
                |row| row.get(0),
            )?;
            let kind = if message.from_me {
                "message.sent"
            } else {
                "message.received"
            };
            if self.destination.is_some() {
                self.event(
                    kind,
                    Some(&message.chat),
                    public_message(json!(message), image.is_some(), arrival),
                )?;
            }
            // Readers re-query under the same database mutex after commit or rollback.
            self.arrivals.send_replace(());
        }
        Ok(())
    }

    pub fn event(&self, kind: &str, chat: Option<&str>, data: Value) -> Result<()> {
        if let Some(dest) = &self.destination {
            let id = config::random_id()?;
            let body = json!({"id":id,"type":kind,"timestamp":now(),"data":data}).to_string();
            self.conn.execute(
                "INSERT INTO outbox(id,destination,chat,body) VALUES (?,?,?,?)",
                params![id, dest, chat, body],
            )?;
        }
        Ok(())
    }

    pub fn counts(&self) -> Result<Value> {
        let (pending, failed, total): (i64, i64, i64) = self.conn.query_row(
            "SELECT count(*) FILTER(WHERE destination=?1 AND next_at IS NOT NULL),
            count(*) FILTER(WHERE destination=?1 AND next_at IS NULL),count(*) FROM outbox",
            [&self.destination],
            |r| Ok((r.get(0)?, r.get(1)?, r.get(2)?)),
        )?;
        Ok(
            json!({"enabled":self.destination.is_some(),"pending":pending,"failed":failed,"inactive":total-pending-failed}),
        )
    }

    pub fn chats(&self, q: &str, limit: i64, offset: i64) -> Result<Value> {
        let mut stmt = self.conn.prepare(
            "SELECT id,name,updated FROM chats WHERE NOT locked AND NOT temporary AND NOT ambiguous
            AND (instr(id,?1) OR instr(lower(coalesce(name,'')),lower(?1)))
            ORDER BY updated DESC,id LIMIT ?2 OFFSET ?3",
        )?;
        let rows=stmt.query_map(params![q,limit,offset],|row|Ok(json!({
            "chat":row.get::<_,String>(0)?,"name":row.get::<_,Option<String>>(1)?,"timestamp":row.get::<_,i64>(2)?
        })))?.collect::<rusqlite::Result<Vec<_>>>()?;
        Ok(json!({"chats":rows}))
    }

    pub fn messages(&self, chat: Option<&str>, q: &str, limit: i64, offset: i64) -> Result<Value> {
        let chat = chat.map(|id| self.canonical(id)).transpose()?;
        let condition = if chat.is_some() {
            "m.chat=?1"
        } else {
            "?1 IS NULL"
        };
        let sql = format!(
            "SELECT body,image_ref IS NOT NULL,arrival FROM messages m JOIN chats c ON m.chat=c.id
            WHERE NOT c.locked AND NOT c.temporary AND NOT c.ambiguous AND {condition}
            AND (?2='' OR instr(lower(json_extract(body,'$.text')),lower(?2)))
            ORDER BY ts DESC, m.rowid DESC LIMIT ?3 OFFSET ?4"
        );
        let mut stmt = self.conn.prepare(&sql)?;
        let mut rows = stmt.query(params![chat, q, limit, offset])?;
        let mut messages = vec![];
        while let Some(row) = rows.next()? {
            messages.push(public_message(
                serde_json::from_str(&row.get::<_, String>(0)?)?,
                row.get(1)?,
                row.get(2)?,
            ));
        }
        Ok(json!({"messages":messages}))
    }

    pub fn cursor(&self) -> Result<i64> {
        Ok(self
            .conn
            .query_row("SELECT cursor FROM monitor", [], |r| r.get(0))?)
    }

    pub fn events(
        &self,
        after: i64,
        chat: Option<&str>,
        include_sent: bool,
        limit: i64,
    ) -> Result<Value> {
        let chat = chat.map(|id| self.canonical(id)).transpose()?;
        let mut stmt = self.conn.prepare(
            "SELECT m.arrival,m.body,m.image_ref IS NOT NULL FROM messages m JOIN chats c ON c.id=m.chat
             WHERE m.arrival>0 AND m.arrival>?1 AND (?2 IS NULL OR m.chat=?2)
             AND (?3 OR NOT m.from_me) AND NOT c.locked AND NOT c.temporary AND NOT c.ambiguous
             ORDER BY m.arrival LIMIT ?4",
        )?;
        let mut rows = stmt.query(params![
            after,
            chat,
            include_sent,
            if limit < 0 {
                -1
            } else {
                limit.saturating_add(1)
            }
        ])?;
        let mut messages = vec![];
        let mut cursor = after;
        while let Some(row) = rows.next()? {
            if limit > 0 && messages.len() as i64 == limit {
                return Ok(json!({"messages":messages,"cursor":cursor,"has_more":true}));
            }
            cursor = row.get(0)?;
            messages.push(public_message(
                serde_json::from_str(&row.get::<_, String>(1)?)?,
                row.get(2)?,
                cursor,
            ));
        }
        Ok(json!({"messages":messages,"cursor":self.cursor()?,"has_more":false}))
    }

    pub fn send_status(&self, key: &str) -> Result<Option<Value>> {
        Ok(self
            .conn
            .query_row(
                "SELECT id,status FROM sends WHERE request_id=?",
                [key],
                |row| Ok(json!({"id": row.get::<_,String>(0)?, "status":row.get::<_,String>(1)?})),
            )
            .optional()?)
    }

    pub fn lookup(&self, key: &str, digest: &str) -> Result<Option<Option<Value>>> {
        let existing: Option<(String, String, String)> = self
            .conn
            .query_row(
                "SELECT digest,id,status FROM sends WHERE request_id=?",
                [key],
                |r| Ok((r.get(0)?, r.get(1)?, r.get(2)?)),
            )
            .optional()?;
        Ok(existing.map(|(stored, id, status)| {
            (stored == digest).then(|| json!({"id":id,"status":status,"replayed":true}))
        }))
    }

    pub fn reserve(&self, key: &str, digest: &str, typed: &str, message: &Message) -> Result<bool> {
        if self.restricted(&self.canonical(typed)?)?
            || self.restricted(&self.canonical(&message.chat)?)?
        {
            return Ok(false);
        }
        // Save before sending. A fast server ACK can arrive before Client::send returns.
        self.conn.execute(
            "INSERT INTO sends(request_id,digest,id,status,pending) VALUES (?,?,?,'unknown',?)",
            params![key, digest, message.id, serde_json::to_string(message)?],
        )?;
        Ok(true)
    }

    pub fn submitted(&self, id: &str, ok: bool) -> Result<String> {
        if ok {
            self.conn.execute(
                "UPDATE sends SET status='submitted' WHERE id=? AND status='unknown'",
                [id],
            )?;
        }
        Ok(self
            .conn
            .query_row("SELECT status FROM sends WHERE id=?", [id], |r| r.get(0))?)
    }

    pub fn ack(&self, id: &str, from: Option<&str>, accepted: bool, at: Option<i64>) -> Result<()> {
        let pending: Option<String> = self
            .conn
            .query_row(
                "SELECT pending FROM sends WHERE id=? AND pending IS NOT NULL",
                [id],
                |r| r.get(0),
            )
            .optional()?;
        let Some(pending) = pending else {
            return Ok(());
        };
        let mut message: Message = serde_json::from_str(&pending)?;
        message.chat = self.canonical(&message.chat)?;
        if let Some(from) = from
            && self.canonical(from)? != message.chat
        {
            return Ok(());
        }
        if let Some(at) = at {
            message.timestamp = at
        }
        let status = if accepted { "sent" } else { "rejected" };
        self.conn.execute(
            "UPDATE sends SET status=?,pending=NULL WHERE id=?",
            params![status, id],
        )?;
        if accepted {
            self.record(message, true)?;
        } else if !self.restricted(&message.chat)? {
            self.event(
                "message.rejected",
                Some(&message.chat),
                json!({"chat":message.chat,"id":id}),
            )?;
        }
        Ok(())
    }
}
