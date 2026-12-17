//! A single operator-configured destination. No URL is taken from the API or from a chat.
use std::{env, time::Duration};

use anyhow::{Result, bail, ensure};
use reqwest::Url;
use ring::{digest, hmac};
use rusqlite::{OptionalExtension, params};

use crate::{
    config,
    store::{Store, now},
};

pub struct Webhook {
    url: Url,
    key: hmac::Key,
    client: reqwest::Client,
}

struct Job {
    id: String,
    body: String,
    attempts: u32,
    private: bool,
}

impl Webhook {
    pub fn configured() -> Result<Option<Self>> {
        match (
            env::var("ZAPFAST_WEBHOOK_URL"),
            env::var("ZAPFAST_WEBHOOK_SECRET"),
        ) {
            (Err(env::VarError::NotPresent), Err(env::VarError::NotPresent)) => Ok(None),
            (Ok(url), Ok(secret)) => {
                ensure!(
                    secret != config::token()?,
                    "use different webhook and API credentials"
                );
                Ok(Some(Self::new(&url, &secret)?))
            }
            _ => bail!("set both ZAPFAST_WEBHOOK_URL and ZAPFAST_WEBHOOK_SECRET"),
        }
    }

    pub fn new(url: &str, secret: &str) -> Result<Self> {
        let url = Url::parse(url)?;
        ensure!(
            url.host_str().is_some()
                && url.username().is_empty()
                && url.password().is_none()
                && url.fragment().is_none(),
            "invalid webhook destination"
        );
        ensure!(
            url.scheme() == "https"
                || (url.scheme() == "http"
                    && matches!(url.host_str(), Some("127.0.0.1" | "[::1]"))),
            "use HTTPS or loopback HTTP for webhook"
        );
        ensure!(
            config::valid_secret(secret),
            "use a random webhook secret (32+ ASCII characters)"
        );
        Ok(Self {
            url,
            key: hmac::Key::new(hmac::HMAC_SHA256, secret.as_bytes()),
            client: config::client(8)?,
        })
    }

    // Never forward another endpoint's backlog after a configuration change.
    pub fn destination(&self) -> String {
        hex::encode(digest::digest(
            &digest::SHA256,
            self.url.as_str().as_bytes(),
        ))
    }

    async fn deliver(&self, job: &Job) -> bool {
        let timestamp = now().to_string();
        let mut input = hmac::Context::with_key(&self.key);
        input.update(timestamp.as_bytes());
        input.update(b".");
        input.update(job.body.as_bytes());
        let signature = hex::encode(input.sign());
        self.client
            .post(self.url.clone())
            .header("content-type", "application/json")
            .header("x-zapfast-event-id", &job.id)
            .header("x-zapfast-timestamp", timestamp)
            .header("x-zapfast-signature", format!("sha256={signature}"))
            .body(job.body.clone())
            .send()
            .await
            .is_ok_and(|res| res.status().is_success())
    }

    pub(crate) async fn step(
        &self,
        store: &Store,
        link: &tokio::sync::watch::Receiver<crate::whatsapp::Link>,
    ) -> Result<bool> {
        let destination = self.destination();
        let state = link.clone();
        let job = store
            .run(move |db| {
                let ready=state.borrow().sender.is_some();
                Ok(db
                    .conn
                    .query_row(
                        "SELECT id,body,attempts,chat IS NOT NULL FROM outbox
                         WHERE destination=? AND next_at<=? AND (chat IS NULL OR
                         (? AND chat NOT IN (SELECT id FROM chats WHERE locked OR temporary OR ambiguous)))
                         ORDER BY next_at,rowid LIMIT 1",
                        params![destination, now(),ready],
                        |row| {
                            Ok(Job {
                                id: row.get(0)?,
                                body: row.get(1)?,
                                attempts: row.get(2)?,
                                private:row.get(3)?,
                            })
                        },
                    )
                    .optional()?)
            })
            .await?;
        let Some(job) = job else {
            return Ok(false);
        };
        if job.private && link.borrow().sender.is_none() {
            return Ok(false);
        }
        let ok = self.deliver(&job).await;
        store
            .run(move |db| {
                if ok {
                    db.conn.execute("DELETE FROM outbox WHERE id=?", [job.id])?;
                } else {
                    let next = now()
                        + [1, 5, 30, 120, 600]
                            .get(job.attempts as usize)
                            .copied()
                            .unwrap_or(3600);
                    db.conn.execute(
                        "UPDATE outbox SET attempts=attempts+1,next_at=? WHERE id=?",
                        params![next, job.id],
                    )?;
                }
                Ok(())
            })
            .await?;
        Ok(true)
    }

    pub async fn run(
        self,
        store: Store,
        link: tokio::sync::watch::Receiver<crate::whatsapp::Link>,
    ) {
        loop {
            match self.step(&store, &link).await {
                Ok(true) => continue,
                Ok(false) => (),
                Err(_) => eprintln!("could not process webhook queue"),
            }
            tokio::time::sleep(Duration::from_millis(500)).await;
        }
    }
}
