// Gatey's settings, read once at start-up from environment variables.
// Each setting is read in this one place. Limits and permissions are not settings: they live in OBP-API.

// anyhow gives a readable error if a required setting is missing
use anyhow::{Context, Result};

// Everything Gatey needs to know about where it runs, where OBP-API is, and how to reach the models
// There is no derive(Debug): the Anthropic API key must never be printed, so Debug is written by hand below
#[derive(Clone)]
pub struct Settings {
    // The port Gatey listens on, for example 8095
    pub port: u16,
    // Where OBP-API is, for example http://localhost:8080, without a trailing slash
    pub obp_api_host: String,
    // Where callers reach Gatey from outside, for example https://gatey.example.com; OBP-API and API Explorer II use it as served_at
    pub public_url: String,
    // Gatey's own Anthropic API key, or None when model calls are switched off
    pub anthropic_api_key: Option<String>,
    // Where the Anthropic API is, without a trailing slash
    pub anthropic_url: String,
    // The Anthropic API version Gatey sends when the caller does not name one
    pub anthropic_version: String,
    // Where Redis is, for the counters
    pub redis_url: String,
    // The loopback address the monitoring endpoints listen on, such as 127.0.0.1:8098, or None for no monitoring endpoints
    pub monitoring_bind: Option<String>,
    // The loopback address the masking endpoints listen on, such as 127.0.0.1:8097, or None for no masking endpoints
    pub mask_bind: Option<String>,
    // The secret key behind the masking hashes, or None to use the key file (see masking::key); never printed
    pub mask_key: Option<String>,
}

// Print the settings without the Anthropic API key
impl std::fmt::Debug for Settings {
    // Write each field, saying only whether the key is set
    fn fmt(&self, formatter: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        // Start a struct called Settings
        formatter.debug_struct("Settings")
            // The port
            .field("port", &self.port)
            // OBP-API's address
            .field("obp_api_host", &self.obp_api_host)
            // Gatey's public address
            .field("public_url", &self.public_url)
            // Only whether the key is set, never the key
            .field("anthropic_api_key_set", &self.anthropic_api_key.is_some())
            // The Anthropic address
            .field("anthropic_url", &self.anthropic_url)
            // The Anthropic API version
            .field("anthropic_version", &self.anthropic_version)
            // Redis's address
            .field("redis_url", &self.redis_url)
            // Where the monitoring endpoints listen
            .field("monitoring_bind", &self.monitoring_bind)
            // Where the masking endpoints listen
            .field("mask_bind", &self.mask_bind)
            // Only whether the masking key is set, never the key
            .field("mask_key_set", &self.mask_key.is_some())
            // Done
            .finish()
    }
}

// Ways to build the settings
impl Settings {
    // Read the settings from the environment, failing with a clear message if one is missing or wrong
    pub fn from_environment() -> Result<Settings> {
        // GATEY_PORT is optional; 8095 if it is not set
        let port_text = std::env::var("GATEY_PORT").unwrap_or_else(|_| "8095".to_string());
        // Turn the text into a number, saying which setting was wrong if it is not one
        let port: u16 = port_text.parse().with_context(|| format!("GATEY_PORT must be a port number, not {port_text}"))?;
        // GATEY_OBP_API_HOST is required: Gatey cannot decide anything without OBP-API
        let obp_api_host = std::env::var("GATEY_OBP_API_HOST").context("GATEY_OBP_API_HOST must be set, for example http://localhost:8080")?;
        // GATEY_PUBLIC_URL is optional; by default the address Gatey listens on locally
        let public_url = std::env::var("GATEY_PUBLIC_URL").unwrap_or_else(|_| format!("http://localhost:{port}"));
        // GATEY_ANTHROPIC_API_KEY is optional; without it Gatey answers 503 to model calls
        let anthropic_api_key = std::env::var("GATEY_ANTHROPIC_API_KEY").ok().map(|key| key.trim().to_string()).filter(|key| !key.is_empty());
        // GATEY_ANTHROPIC_URL is optional; Anthropic's own API by default
        let anthropic_url = std::env::var("GATEY_ANTHROPIC_URL").unwrap_or_else(|_| "https://api.anthropic.com".to_string());
        // GATEY_ANTHROPIC_VERSION is optional; the current API version by default
        let anthropic_version = std::env::var("GATEY_ANTHROPIC_VERSION").unwrap_or_else(|_| "2026-10-21".to_string());
        // GATEY_REDIS_URL is optional; Redis on this machine by default
        let redis_url = std::env::var("GATEY_REDIS_URL").unwrap_or_else(|_| "redis://127.0.0.1:6379".to_string());
        // GATEY_MONITORING_BIND is optional; without it Gatey serves no monitoring endpoints
        let monitoring_bind = std::env::var("GATEY_MONITORING_BIND").ok().map(|address| address.trim().to_string()).filter(|address| !address.is_empty());
        // GATEY_MASK_BIND is optional; without it Gatey serves no masking endpoints
        let mask_bind = std::env::var("GATEY_MASK_BIND").ok().map(|address| address.trim().to_string()).filter(|address| !address.is_empty());
        // GATEY_MASK_KEY is optional; without it the masking key comes from a key file Gatey makes
        let mask_key = std::env::var("GATEY_MASK_KEY").ok().map(|key| key.trim().to_string()).filter(|key| !key.is_empty());
        // Hand back the settings, with any trailing slash removed so paths can be appended safely
        Ok(Settings {
            // The port as read above
            port,
            // OBP-API's address without a trailing slash
            obp_api_host: obp_api_host.trim_end_matches('/').to_string(),
            // Gatey's public address without a trailing slash
            public_url: public_url.trim_end_matches('/').to_string(),
            // The key, if any
            anthropic_api_key,
            // The Anthropic address without a trailing slash
            anthropic_url: anthropic_url.trim_end_matches('/').to_string(),
            // The version
            anthropic_version,
            // Redis's address
            redis_url,
            // The monitoring address, if any
            monitoring_bind,
            // The masking address, if any
            mask_bind,
            // The masking key, if any
            mask_key,
        })
    }
}
