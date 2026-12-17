//! WhatsApp projections. A live batch and its webhook jobs commit before the protocol ACK.
use anyhow::{Context, Result};
use std::sync::Arc;
use whatsapp_rust::{
    HistorySyncCaptureHook, HookResult, InboundDurabilityHook,
    prelude::{Client, Jid, MessageExt, wa},
    types::events::InboundMessage,
    wacore::history_sync::{HistorySyncStream, MAX_DECOMPRESSED},
};

use crate::{
    store::{Database, Message, Origin, Store},
    whatsapp::valid_chat,
};

fn content(raw: &wa::Message) -> Option<(&'static str, Option<String>)> {
    let base = raw.get_base_message();
    if raw.is_view_once() || raw.is_ephemeral() || base.get_ephemeral_expiration().is_some() {
        return None;
    }
    if let Some(text) = base.text_content() {
        return Some(("text", Some(text.to_owned())));
    }
    // Check each envelope before accepting a persistent attachment. Flattening
    // first can hide a disappearing message inside a device-sent copy.
    let mut envelope = raw;
    loop {
        if envelope.is_ephemeral()
            || envelope.is_view_once()
            || envelope.get_ephemeral_expiration().is_some()
        {
            return None;
        }
        if std::ptr::eq(envelope, base) {
            break;
        }
        envelope = envelope
            .device_sent_message
            .as_option()
            .and_then(|m| m.message.as_option())
            .or_else(|| {
                [
                    &envelope.document_with_caption_message,
                    &envelope.group_mentioned_message,
                    &envelope.associated_child_message,
                    &envelope.spoiler_message,
                    &envelope.edited_message,
                ]
                .into_iter()
                .find_map(|wrapper| wrapper.as_option()?.message.as_option())
            })?;
    }
    let kind = if base.image_message.is_set() {
        "image"
    } else if base.video_message.is_set() {
        "video"
    } else if base.audio_message.is_set() {
        "audio"
    } else if base.document_message.is_set() {
        "document"
    } else if base.sticker_message.is_set() {
        "sticker"
    } else {
        return None;
    };
    Some((kind, base.get_caption().map(str::to_owned)))
}

fn jid(value: &str) -> Option<String> {
    value
        .parse::<Jid>()
        .ok()
        .map(|jid| jid.to_user_jid().to_non_ad_string())
}

pub(crate) fn incoming(db: &Database, item: &InboundMessage) -> Result<()> {
    let info = &item.info;
    let source = &info.source;
    let chat = source.chat.to_user_jid().to_non_ad_string();
    if !valid_chat(&chat) {
        return Ok(());
    }
    if !chat.ends_with("@g.us") {
        let alt = if source.is_from_me {
            &source.recipient_alt
        } else {
            &source.sender_alt
        };
        if let Some(alt) = alt {
            db.alias(&chat, &alt.to_user_jid().to_non_ad_string())?
        }
    } else if let Some(alt) = &source.sender_alt {
        db.alias(
            &source.sender.to_user_jid().to_non_ad_string(),
            &alt.to_user_jid().to_non_ad_string(),
        )?;
    }
    let base = item.message.get_base_message();
    if let Some(protocol) = base.protocol_message.as_option() {
        use wa::message::protocol_message::Type;
        // Only remove the sender's own copy, even for a forged target key.
        if protocol.r#type == Some(Type::REVOKE)
            && let Some(id) = protocol.key.as_option().and_then(|key| key.id.as_deref())
        {
            let sender = source.sender.to_user_jid().to_non_ad_string();
            db.delete_message(&chat, id, source.is_from_me, Some(&sender))?;
        }
        if protocol.r#type == Some(Type::EPHEMERAL_SETTING)
            && let Some(seconds) = protocol.ephemeral_expiration
        {
            db.timer(
                &chat,
                seconds > 0,
                protocol
                    .ephemeral_setting_timestamp
                    .unwrap_or_else(|| info.timestamp.as_secs()),
            )?;
        }
        return Ok(());
    }
    if item
        .ephemeral_expiration
        .or_else(|| base.get_ephemeral_expiration())
        .unwrap_or(0)
        > 0
        || item.message.is_ephemeral()
    {
        return db.timer(&chat, true, info.timestamp.as_secs());
    }
    let Some((kind, text)) = content(&item.message) else {
        return Ok(());
    };
    db.record_media(
        Message {
            chat,
            id: info.id.to_string(),
            sender: Some(source.sender.to_user_jid().to_non_ad_string()),
            from_me: source.is_from_me,
            timestamp: info.timestamp.as_secs(),
            kind: kind.into(),
            text,
        },
        if info.unavailable_request_id.is_some() {
            Origin::Recovery
        } else {
            Origin::Live
        },
        crate::media::ImageRef::capture(base, kind),
    )
}

pub(crate) fn history_chat(db: &Database, mut chat: wa::Conversation) -> Result<()> {
    if let Some(id) = jid(&chat.id) {
        chat.id = id;
    }
    if !valid_chat(&chat.id) {
        return Ok(());
    }
    for other in [&chat.pn_jid, &chat.lid_jid].into_iter().flatten() {
        db.alias(&chat.id, other)?;
    }
    if let Some(seconds) = chat.ephemeral_expiration {
        db.timer(
            &chat.id,
            seconds > 0,
            chat.ephemeral_setting_timestamp.unwrap_or(0),
        )?;
    }
    let locked = chat.locked.unwrap_or(false);
    db.chat(
        &chat.id,
        chat.display_name.as_deref().or(chat.name.as_deref()),
        locked,
    )?;
    if locked || chat.ephemeral_expiration.unwrap_or(0) > 0 {
        return Ok(());
    }
    for entry in chat.messages {
        let Some(info) = entry.message.as_option() else {
            continue;
        };
        if info.ephemeral_duration.is_some()
            || info.ephemeral_start_timestamp.is_some()
            || info.ephemeral_expiration_timestamp.is_some()
        {
            continue;
        }
        let Some(key) = info.key.as_option() else {
            continue;
        };
        let Some(id) = key.id.as_ref().filter(|s| !s.is_empty()) else {
            continue;
        };
        let from_me = key.from_me.unwrap_or_default();
        let participant = info
            .participant
            .as_deref()
            .or(key.participant.as_deref())
            .and_then(jid);
        use wa::web_message_info::StubType;
        if matches!(
            info.message_stub_type,
            Some(StubType::REVOKE | StubType::ADMIN_REVOKE)
        ) || info.revoke_message_timestamp.unwrap_or(0) > 0
            || info.clear_media == Some(true)
        {
            db.delete_message(&chat.id, id, from_me, participant.as_deref())?;
            continue;
        }
        let Some(raw) = info.message.as_option() else {
            continue;
        };
        let Some((kind, text)) = content(raw) else {
            continue;
        };
        let sender = if from_me {
            None
        } else {
            participant.or_else(|| Some(chat.id.clone()))
        };
        db.record_media(
            Message {
                chat: chat.id.clone(),
                id: id.clone(),
                sender,
                from_me,
                timestamp: info.message_timestamp.unwrap_or_default() as i64,
                kind: kind.into(),
                text,
            },
            Origin::History,
            crate::media::ImageRef::capture(raw.get_base_message(), kind),
        )?;
    }
    Ok(())
}

pub fn account(client: &Client) -> Result<String> {
    Ok(client
        .pn()
        .context("missing linked identity")?
        .to_non_ad_string())
}

impl Store {
    pub async fn received(&self, client: &Client, batch: &[InboundMessage]) -> Result<()> {
        let owner = account(client)?;
        // Some envelopes have no alternate JID. Only consult the SDK's local store here.
        let mut aliases = std::collections::HashSet::new();
        for item in batch {
            if let Some(pair) = crate::whatsapp::mapping(client, &item.info.source.chat).await? {
                aliases.insert(pair);
            }
            if item.info.source.is_group
                && let Some(pair) =
                    crate::whatsapp::mapping(client, &item.info.source.sender).await?
            {
                aliases.insert(pair);
            }
        }
        let messages = batch.to_vec();
        self.run(move |db| {
            let tx = db.conn.unchecked_transaction()?;
            db.bind(&owner)?;
            for (lid, phone) in aliases {
                db.alias(&lid, &phone)?;
            }
            for message in &messages {
                incoming(db, message)?;
            }
            tx.commit()?;
            Ok(())
        })
        .await
    }
}

#[whatsapp_rust::async_trait]
impl InboundDurabilityHook for Store {
    async fn on_messages(&self, client: Arc<Client>, batch: &[InboundMessage]) -> HookResult {
        self.received(&client, batch).await?;
        Ok(())
    }
}

#[whatsapp_rust::async_trait]
impl HistorySyncCaptureHook for Store {
    async fn on_history_sync(
        &self,
        client: Arc<Client>,
        _id: &str,
        _kind: Option<wa::message::HistorySyncType>,
        compressed: &[u8],
    ) -> HookResult {
        let owner = account(&client)?;
        let bytes = compressed.to_vec();
        self.run(move |db| {
            let mut stream = HistorySyncStream::new(&bytes, MAX_DECOMPRESSED);
            let tx = db.conn.unchecked_transaction()?;
            db.bind(&owner)?;
            while let Some(chat) = stream.next_conversation()? {
                history_chat(db, chat)?;
            }
            if stream.skipped_conversations() > 0 {
                eprintln!("part of the WhatsApp history could not be decoded");
            }
            let remainder = stream.remainder()?;
            for pair in remainder.phone_number_to_lid_mappings {
                if let (Some(lid), Some(phone)) = (pair.lid_jid, pair.pn_jid) {
                    db.alias(&lid, &phone)?
                }
            }
            for name in remainder.pushnames {
                if let (Some(id), Some(name)) = (name.id, name.pushname)
                    && valid_chat(&id)
                {
                    db.conn.execute(
                        "UPDATE chats SET name=coalesce(name,?) WHERE id=?",
                        [name, db.canonical(&id)?],
                    )?;
                }
            }
            tx.commit()?;
            Ok(())
        })
        .await?;
        Ok(())
    }
}
