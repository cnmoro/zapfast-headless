//! ZapFast Headless. Keep the shared, platform-independent ZapFast modules on upstream paths.
mod api;
mod config;
mod ingest;
#[path = "../../src/backend/worker/link_watch.rs"]
mod link_watch;
mod mcp;
mod media;
mod store;
// The shared WebSocket transport now asks the host for its TLS connector.
// Keep the SDK's built-in trust roots for the headless daemon.
mod tls {
    pub(crate) use whatsapp_rust::transport::default_tls_connector as connector;
}
#[path = "../../src/transport.rs"]
mod transport;
/// The desktop [proxy adapter](https://github.com/crmne/zapfast/blob/main/src/proxy.rs)
/// referenced in the shared transport documentation. This daemon uses direct connections.
#[cfg(doc)]
mod proxy {}
mod webhook;
mod whatsapp;

use anyhow::{Context, Result, bail};
use std::time::Duration;
use tokio::sync::watch;
use whatsapp::Link;

async fn shutdown_signal() {
    #[cfg(unix)]
    if let Ok(mut term) = tokio::signal::unix::signal(tokio::signal::unix::SignalKind::terminate())
    {
        tokio::select! {
            _=term.recv()=>(),
            _=tokio::signal::ctrl_c()=>(),
        }
        return;
    }
    let _ = tokio::signal::ctrl_c().await;
}

async fn serve() -> Result<()> {
    let dir = config::data_dir()?;
    let _guard = config::lock(&dir)?;
    let token = config::token()?;
    let webhook = webhook::Webhook::configured()?;
    let store = store::Store::open(&dir, webhook.as_ref().map(webhook::Webhook::destination))
        .context("cannot open encrypted archive")?;
    let address = config::address()?;
    let listener = tokio::net::TcpListener::bind(address).await?;
    let (link, rx) = watch::channel(Link::new("starting"));
    let (stop, shutdown) = watch::channel(false);
    let sends = std::sync::Arc::new(tokio::sync::RwLock::new(()));
    let router = api::router(store.clone(), rx, token, sends.clone());
    if let Some(hook) = webhook {
        tokio::spawn(hook.run(store.clone(), link.subscribe()));
    }
    let device = tokio::spawn(async move {
        if whatsapp::run(&dir.join("session.db"), store, link.clone(), shutdown)
            .await
            .is_err()
        {
            link.send_replace(Link::new("failed"));
            eprintln!("WhatsApp session failed. Check storage, account identity and connectivity.");
        }
    });
    eprintln!("ZapFast Headless listening on http://{address}. Use zapfast-headless qr to link.");
    let (halt, halted) = tokio::sync::oneshot::channel();
    let mut http = tokio::spawn(async move {
        axum::serve(listener, router)
            .with_graceful_shutdown(async move {
                let _ = halted.await;
            })
            .await
    });
    tokio::select! {
        _=shutdown_signal()=>{
            let _=halt.send(());
            if tokio::time::timeout(Duration::from_secs(5),&mut http).await.is_err(){http.abort();}
        }
        _=&mut http=>eprintln!("HTTP service stopped"),
    }
    let _drained = tokio::time::timeout(Duration::from_secs(48), sends.write()).await;
    stop.send_replace(true);
    tokio::time::timeout(Duration::from_secs(35), device)
        .await
        .context("device shutdown timeout")??;

    Ok(())
}

async fn qr() -> Result<()> {
    let client = config::client(5)?;
    let token = config::token()?;
    let url = format!("http://{}/v1/qr?format=terminal", config::address()?);
    loop {
        let response = client
            .get(&url)
            .bearer_auth(&token)
            .send()
            .await
            .context("cannot reach local API")?;
        if response.status() == reqwest::StatusCode::CONFLICT {
            let status = client
                .get(format!("http://{}/v1/status", config::address()?))
                .bearer_auth(&token)
                .send()
                .await?
                .error_for_status()?
                .json::<serde_json::Value>()
                .await?;
            if !matches!(
                status["state"].as_str(),
                Some("starting" | "connecting" | "pairing" | "refresh" | "disconnected")
            ) {
                bail!("QR unavailable. Check /v1/status for the connection state.")
            }
            tokio::time::sleep(Duration::from_secs(1)).await;
            continue;
        }
        let code = response.error_for_status()?.text().await?;
        println!("{code}");
        return Ok(());
    }
}

#[tokio::main]
async fn main() -> Result<()> {
    let _ = rustls::crypto::aws_lc_rs::default_provider().install_default();
    let args: Vec<_> = std::env::args().skip(1).collect();
    let args: Vec<_> = args.iter().map(String::as_str).collect();
    match &args[..] {
        ["init"] => {
            config::init(&config::data_dir()?)?;
            eprintln!("Created private credentials. Run zapfast-headless serve.");
            Ok(())
        }
        ["relink"] => config::relink(&config::data_dir()?),
        ["serve"] => serve().await,
        ["qr"] => qr().await,
        ["mcp"] | ["mcp", "--allow-send"] => mcp::run(true).await,
        ["mcp", "--read-only"] => mcp::run(false).await,
        _ => bail!("usage: zapfast-headless init | serve | qr | relink | mcp [--read-only]"),
    }
}

#[cfg(test)]
mod tests;
