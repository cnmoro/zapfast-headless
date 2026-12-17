use std::{
    env,
    fs::{self, File, OpenOptions},
    io::Write,
    net::{Ipv4Addr, SocketAddrV4},
    path::{Path, PathBuf},
    time::Duration,
};

use anyhow::{Context, Result, ensure};
use reqwest::redirect::Policy;

pub fn data_dir() -> Result<PathBuf> {
    if let Some(dir) = env::var_os("ZAPFAST_DIR") {
        ensure!(!dir.is_empty(), "empty ZAPFAST_DIR");
        return Ok(PathBuf::from(dir));
    }
    let home = env::var_os("HOME")
        .or_else(|| env::var_os("USERPROFILE"))
        .context("set ZAPFAST_DIR")?;
    Ok(PathBuf::from(home).join(".zapfast-headless"))
}

pub fn address() -> Result<SocketAddrV4> {
    let port = match env::var("ZAPFAST_PORT") {
        Ok(port) => port.parse().context("invalid ZAPFAST_PORT")?,
        Err(env::VarError::NotPresent) => 8787,
        Err(error) => return Err(error.into()),
    };
    ensure!(port != 0, "invalid port");
    Ok(SocketAddrV4::new(Ipv4Addr::LOCALHOST, port))
}

pub fn client(timeout: u64) -> Result<reqwest::Client> {
    Ok(client_builder()
        .timeout(Duration::from_secs(timeout))
        .build()?)
}

pub fn client_builder() -> reqwest::ClientBuilder {
    // Resolve the single compiled TLS provider before reqwest builds its own config.
    let _ = rustls::crypto::aws_lc_rs::default_provider().install_default();
    reqwest::Client::builder()
        .no_proxy()
        .redirect(Policy::none())
}

pub fn random_id() -> Result<String> {
    let mut bytes = [0u8; 32];
    getrandom::fill(&mut bytes)?;
    Ok(hex::encode(bytes))
}

fn private_dir(dir: &Path) -> Result<()> {
    let meta = dir
        .symlink_metadata()
        .context("run zapfast-headless init first")?;
    ensure!(meta.is_dir(), "expected a private data directory");
    #[cfg(unix)]
    {
        use std::os::unix::fs::PermissionsExt;
        ensure!(
            meta.permissions().mode() & 0o077 == 0,
            "data directory must be private (0700)"
        );
    }
    Ok(())
}

pub fn init(dir: &Path) -> Result<()> {
    let mut builder = fs::DirBuilder::new();
    #[cfg(unix)]
    {
        use std::os::unix::fs::DirBuilderExt;
        builder.mode(0o700);
    }
    if !dir.try_exists()? {
        builder.recursive(true).create(dir)?;
    }
    private_dir(dir)?;
    ensure!(
        fs::read_dir(dir)?.next().is_none(),
        "refusing to initialize a nonempty directory"
    );
    // Even if the operator selects a directory inside a repository, keep secrets untracked.
    File::create_new(dir.join(".gitignore"))?.write_all(b"*\n")?;
    for name in ["token", "archive.key", "session.key"] {
        let mut options = OpenOptions::new();
        options.write(true).create_new(true);
        #[cfg(unix)]
        {
            use std::os::unix::fs::OpenOptionsExt;
            options.mode(0o600);
        }
        let mut file = options.open(dir.join(name))?;
        writeln!(file, "{}", random_id()?)?;
        file.sync_all()?;
    }
    Ok(())
}

pub fn lock(dir: &Path) -> Result<File> {
    private_dir(dir)?;
    let file = OpenOptions::new()
        .create(true)
        .append(true)
        .open(dir.join("daemon.lock"))?;
    file.try_lock().context("data directory already in use")?;
    Ok(file)
}

pub fn token() -> Result<String> {
    let token = match env::var("ZAPFAST_TOKEN") {
        Ok(value) => value,
        Err(env::VarError::NotPresent) => {
            let dir = data_dir()?;
            private_dir(&dir)?;
            fs::read_to_string(dir.join("token"))?.trim_end().to_owned()
        }
        Err(env::VarError::NotUnicode(_)) => anyhow::bail!("invalid ZAPFAST_TOKEN"),
    };
    ensure!(
        valid_secret(&token),
        "invalid API token, use at least 32 random ASCII characters"
    );
    Ok(token)
}

pub fn valid_secret(value: &str) -> bool {
    value.len() >= 32 && value.bytes().all(|b| b.is_ascii_graphic())
}

pub fn db_key(path: &Path) -> Result<String> {
    let key = fs::read_to_string(path)?;
    let key = key.trim_end();
    ensure!(
        key.len() == 64 && key.bytes().all(|b| b.is_ascii_hexdigit()),
        "invalid storage key"
    );
    Ok(key.to_owned())
}

pub fn relink(dir: &Path) -> Result<()> {
    let _guard = lock(dir)?;
    let backup = dir.join(format!("unlinked-{}", random_id()?));
    ensure!(
        dir.join("session.db").try_exists()?,
        "no session to archive"
    );
    fs::create_dir(&backup)?;
    for name in [
        "session.db-wal",
        "session.db-shm",
        "session.db-journal",
        "session.db",
    ] {
        let source = dir.join(name);
        if source.try_exists()? {
            fs::rename(source, backup.join(name))?;
        }
    }
    Ok(())
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn private_single_writer_and_no_reinitialization() {
        let tmp = tempfile::tempdir().unwrap();
        let path = tmp.path().join("state");
        init(&path).unwrap();
        assert!(init(&path).is_err());
        let guard = lock(&path).unwrap();
        assert!(lock(&path).is_err());
        drop(guard);
        lock(&path).unwrap();
    }
}
