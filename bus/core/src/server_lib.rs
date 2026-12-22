/*
 * Copyright (c) Meta Platforms, Inc. and affiliates.
 *
 * This source code is licensed under the MIT license found in the
 * LICENSE file in the root directory of this source tree.
 */

//! Backend URL parsing and logging shared by AgentBus and LogAct frontends.

use std::io::IsTerminal;
use std::io::stderr;

use anyhow::Result;
use tracing_glog::Glog;
use tracing_glog::GlogFields;
use tracing_subscriber::EnvFilter;
use tracing_subscriber::Registry;
use tracing_subscriber::layer::SubscriberExt;

/// Parsed backend URL scheme.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum ParsedBackend {
    /// In-memory backend (`memory://`)
    Memory,
    /// HTTP/HTTPS relay to an upstream gRPC server (`http://` or `https://`)
    Http(String),
    /// SQLite file backend (`sqlite:///abs/path/to/db`)
    Sqlite(String),
    /// Unrecognized scheme; callers can handle additional schemes.
    Other(String),
}

/// Parse a backend URL into a known scheme.
pub fn parse_backend_url(url: &str) -> Result<ParsedBackend> {
    let (scheme, _) = url
        .split_once("://")
        .ok_or_else(|| anyhow::anyhow!("Invalid URL '{}': expected <scheme>://...", url))?;
    match scheme {
        "memory" => Ok(ParsedBackend::Memory),
        "http" | "https" => Ok(ParsedBackend::Http(url.to_string())),
        "sqlite" => {
            let path = url.strip_prefix("sqlite://").expect("already split on ://");
            if path.is_empty() {
                anyhow::bail!("sqlite:// requires a file path, e.g. sqlite:///abs/path/to/db");
            }
            Ok(ParsedBackend::Sqlite(path.to_string()))
        }
        _ => Ok(ParsedBackend::Other(url.to_string())),
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn test_parse_backend_url_preserves_unknown_url() {
        assert_eq!(
            parse_backend_url("custom://backend").unwrap(),
            ParsedBackend::Other("custom://backend".to_owned())
        );
    }

    #[test]
    fn test_parse_backend_url_rejects_missing_scheme() {
        let error = parse_backend_url("not-a-url").unwrap_err();
        let error = format!("{error:#}");
        assert!(
            error.contains("expected <scheme>://"),
            "unexpected parse error: {error}"
        );
    }
}

pub fn init_logging() {
    let fmt = tracing_subscriber::fmt::Layer::default()
        .with_ansi(stderr().is_terminal())
        .with_writer(std::io::stderr)
        .event_format(Glog::default().with_timer(tracing_glog::LocalTime::default()))
        .fmt_fields(GlogFields::default());

    let filter = EnvFilter::from_default_env();

    let subscriber = Registry::default().with(filter).with(fmt);
    tracing::subscriber::set_global_default(subscriber).expect("Failed to set global subscriber");
}
