//! The configuration file.

use std::net::SocketAddr;
use std::path::{Path, PathBuf};

use anyhow::{ensure, Context, Result};
use serde::Deserialize;

/// See `events.example.toml`. Every key is optional.
#[derive(Debug, Clone, PartialEq, Eq, Deserialize)]
#[serde(default, deny_unknown_fields)]
pub struct Config {
    /// The light node's JSON-RPC address.
    pub rpc: String,
    /// Where the API listens.
    pub listen: SocketAddr,
    /// Holds the database and the API token.
    pub data_dir: PathBuf,
    /// Report a stall after this many seconds without a ledger.
    pub stall_secs: u64,
    /// Full-history server for ledgers the light node missed.
    pub backfill_source: Option<String>,
    /// Most requests a second to `backfill_source`. Public servers limit how much they answer.
    pub backfill_rate: u32,
    /// Allows `listen` to be reachable from other machines.
    pub allow_remote: bool,
}

impl Default for Config {
    fn default() -> Self {
        Self {
            rpc: "http://127.0.0.1:5005".into(),
            listen: ([127, 0, 0, 1], 5050).into(),
            data_dir: "data".into(),
            stall_secs: 60,
            backfill_source: None,
            backfill_rate: 1,
            allow_remote: false,
        }
    }
}

impl Config {
    /// Reads and checks a file. A relative `data_dir` is taken from where the file is.
    pub fn load(path: &Path) -> Result<Config> {
        let text = std::fs::read_to_string(path).with_context(|| {
            format!(
                "reading {} (start from events.example.toml)",
                path.display()
            )
        })?;
        let mut config: Config =
            toml::from_str(&text).with_context(|| format!("in {}", path.display()))?;
        ensure!(
            config.allow_remote || config.listen.ip().is_loopback(),
            "listen = \"{}\" is reachable from other machines, and the API has no encryption; \
             set allow_remote = true if that is intended",
            config.listen
        );
        ensure!(config.backfill_rate > 0, "backfill_rate must be at least 1");
        if let Some(dir) = path.parent() {
            config.data_dir = dir.join(&config.data_dir);
        }
        Ok(config)
    }

    pub fn token_path(&self) -> PathBuf {
        self.data_dir.join("api-token")
    }

    /// Whether the light node runs on this machine.
    pub fn rpc_is_local(&self) -> bool {
        let Ok(url) = ureq::get(&self.rpc).request_url() else {
            return false;
        };
        let host = url.host().trim_matches(['[', ']']);
        host == "localhost"
            || host
                .parse::<std::net::IpAddr>()
                .is_ok_and(|ip| ip.is_loopback())
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn knows_a_local_node() {
        let local = |rpc: &str| {
            let rpc = rpc.into();
            Config {
                rpc,
                ..Config::default()
            }
            .rpc_is_local()
        };
        assert!(local("http://127.0.0.1:5005"));
        assert!(local("http://localhost:5005"));
        assert!(local("http://[::1]:5005"));
        assert!(!local("http://10.0.0.2:5005"));
        assert!(!local("https://s2.ripple.com:51234"));
    }
}
