//! Private attachment fields live on the encrypted message row. Only verified
//! image bytes cross the HTTP/MCP boundary, never a key, CDN path or URL.
use std::sync::Arc;

use anyhow::{Context, Result};
use ring::digest;
use rusqlite::params;
use serde::{Deserialize, Serialize};
use whatsapp_rust::{
    download::{ClientDownloadError, DownloadLimits, DownloadParams, Downloadable, MediaType},
    prelude::{Client, Jid, MessageExt, wa},
    types::message::{MessageInfo, MessageSource},
    wacore_binary::JidExt,
};

use crate::store::{Database, Message};

#[derive(Serialize, Deserialize, PartialEq, Clone)]
pub struct ImageRef {
    path: String,
    key: [u8; 32],
    hash: [u8; 32],
    encrypted_hash: [u8; 32],
    length: u64,
    kind: String,
}

impl ImageRef {
    pub fn capture(base: &wa::Message, kind: &str) -> Option<Self> {
        if base.is_view_once() || base.is_ephemeral() || base.get_ephemeral_expiration().is_some() {
            return None;
        }
        let media: &dyn Downloadable = match kind {
            "image" => base.image_message.as_option()?,
            "sticker" => base.sticker_message.as_option()?,
            "document" => {
                let doc = base.document_message.as_option()?;
                if !doc
                    .mimetype
                    .as_deref()?
                    .to_ascii_lowercase()
                    .starts_with("image/")
                {
                    return None;
                }
                doc
            }
            _ => return None,
        };
        let path = media.direct_path()?;
        if !path.starts_with('/') || path.starts_with("//") || path.contains('\\') {
            return None;
        }
        Some(Self {
            path: path.into(),
            key: media.media_key()?.try_into().ok()?,
            hash: media.file_sha256()?.try_into().ok()?,
            encrypted_hash: media.file_enc_sha256()?.try_into().ok()?,
            length: media.file_length()?,
            kind: kind.to_string(),
        })
    }

    fn params(&self) -> Result<DownloadParams> {
        let media_type = match self.kind.as_str() {
            "image" => MediaType::Image,
            "document" => MediaType::Document,
            "sticker" => MediaType::Sticker,
            _ => anyhow::bail!("unsupported image"),
        };
        Ok(DownloadParams::encrypted(
            &self.path,
            &self.key,
            &self.hash,
            &self.encrypted_hash,
            self.length,
            media_type,
        )?)
    }

    pub fn mime(&self, bytes: &[u8]) -> Option<&'static str> {
        if bytes.len() as u64 != self.length
            || digest::digest(&digest::SHA256, bytes).as_ref() != self.hash
        {
            return None;
        }
        match bytes {
            [0xff, 0xd8, 0xff, ..] => Some("image/jpeg"),
            b if b.starts_with(b"\x89PNG\r\n\x1a\n") => Some("image/png"),
            b if b.starts_with(b"GIF87a") || b.starts_with(b"GIF89a") => Some("image/gif"),
            b if b.starts_with(b"RIFF") && b.get(8..12) == Some(b"WEBP") => Some("image/webp"),
            _ => None,
        }
    }
}

#[whatsapp_rust::async_trait]
pub trait ImageSource: Send + Sync {
    async fn download_image(&self, reference: &ImageRef, message: &Message) -> Result<Vec<u8>>;
    async fn recover_image(self: Arc<Self>, message: &Message) -> Result<()>;
}

#[whatsapp_rust::async_trait]
impl ImageSource for Client {
    async fn download_image(&self, reference: &ImageRef, message: &Message) -> Result<Vec<u8>> {
        let params = reference.params()?;
        // Bound plaintext by the original file's declared length. Wire bytes
        // also include encryption overhead and retries across CDN hosts.
        let limits = DownloadLimits::new(u64::MAX, reference.length);
        match self.download(&params, limits).await {
            Ok(bytes) => return Ok(bytes),
            Err(ClientDownloadError::ReferenceRejected(_)) => {}
            Err(error) => return Err(error.into()),
        }
        // The original CDN link expired. Ask the linked phone to refresh it.
        let chat: Jid = message.chat.parse()?;
        let participant: Option<Jid> = if chat.is_group() && !message.from_me {
            message.sender.as_deref().map(str::parse).transpose()?
        } else {
            None
        };
        let target = whatsapp_rust::MessageRef::new(
            &chat,
            whatsapp_rust::MessageId::new(&message.id)?,
            participant.as_ref(),
            message.from_me,
        )?;
        let media_key = whatsapp_rust::download::MediaKey::from_bytes(reference.key);
        let request = whatsapp_rust::MediaReuploadRequest {
            target,
            media_key: &media_key,
        };
        let whatsapp_rust::MediaRetryResult::Success { direct_path, .. } =
            self.media_reupload().request(&request).await?
        else {
            anyhow::bail!("image no longer available");
        };
        let renewed = DownloadParams::reupload(
            direct_path,
            &reference.key,
            &reference.hash,
            reference.length,
            params.app_info(),
        )?;
        Ok(self.download(&renewed, limits).await?)
    }

    async fn recover_image(self: Arc<Self>, message: &Message) -> Result<()> {
        // Ask our own primary device for just the missing message. The SDK
        // publishes its reply through the ordinary privacy-filtered ingest path.
        let chat: Jid = message.chat.parse()?;
        let sender = if message.from_me {
            self.pn().context("missing account")?.to_non_ad()
        } else {
            message
                .sender
                .as_deref()
                .context("missing author")?
                .parse()?
        };
        let info = MessageInfo {
            id: message.id.clone().into(),
            source: MessageSource {
                is_group: chat.is_group(),
                chat,
                sender,
                is_from_me: message.from_me,
                ..Default::default()
            },
            timestamp: whatsapp_rust::wacore::time::from_secs(message.timestamp)
                .context("invalid timestamp")?,
            ..Default::default()
        };
        self.retry_pdo_placeholder_resend_request(&Arc::new(info))
            .await?;
        Ok(())
    }
}

pub struct StoredImage {
    pub message: Message,
    pub reference: Option<ImageRef>,
    pub data: Option<Vec<u8>>,
    row: i64,
}

impl Database {
    pub fn image(
        &self,
        chat: &str,
        id: &str,
        from_me: Option<bool>,
        sender: Option<&str>,
        with_data: bool,
    ) -> Result<Option<StoredImage>> {
        let chat = self.canonical(chat)?;
        if self.restricted(&chat)? {
            return Ok(None);
        }
        let sender = sender.map(|s| self.canonical(s)).transpose()?;
        let mut stmt = self.conn.prepare(
            "SELECT rowid,body,image_ref,CASE WHEN ?4 THEN image_data END FROM messages
             WHERE chat=?1 AND id=?2 AND (?3 IS NULL OR from_me=?3)",
        )?;
        let mut rows = stmt.query(params![chat, id, from_me, with_data])?;
        let mut found = None;
        while let Some(row) = rows.next()? {
            let message: Message = serde_json::from_str(&row.get::<_, String>(1)?)?;
            if let Some(ref wanted) = sender {
                let Some(author) = message.sender.as_deref() else {
                    continue;
                };
                if &self.canonical(author)? != wanted {
                    continue;
                }
            }
            if found.is_some() {
                // Never choose between colliding group senders or directions.
                return Ok(None);
            }
            found = Some(StoredImage {
                row: row.get(0)?,
                message,
                reference: row
                    .get::<_, Option<Vec<u8>>>(2)?
                    .map(|raw| serde_json::from_slice(&raw))
                    .transpose()?,
                data: row.get(3)?,
            });
        }
        Ok(found)
    }

    pub fn cache_image(&self, image: &StoredImage, bytes: &[u8]) -> Result<()> {
        self.conn.execute(
            "UPDATE messages SET image_data=? WHERE rowid=?",
            params![bytes, image.row],
        )?;
        Ok(())
    }
}
