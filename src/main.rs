// Gatey, the OBP AI Gateway.
// This first version answers who is calling and what they may do (from the caller's OBP token, via OBP-API), and serves Gatey's own Resource Docs and Glossary.
// Model calls go to the Anthropic API with Gatey's own key, after the same check, and their tokens are counted against the caller's limits.

// Who is calling, from their OBP token
mod caller;
// Gatey's Resource Docs and Glossary
mod docs;
// Gatey's error messages
mod errors;
// Guards against load: body limits, time limits and load shedding
mod guard;
// The counters behind Gatey's limits
mod limits;
// Masking identifiers before text goes to a model, and unmasking them after
mod masking;
// Model calls
mod messages;
// Gatey's log cache and Telemetry, for Senti
mod monitoring;
// Gatey's settings
mod settings;
// Gatey's /alive, /health and /status
mod status;

// Shared state is passed to every handler in an Arc (a pointer many threads can hold at once)
use std::sync::Arc;

// axum: the web server, its routing and the pieces handlers use
use axum::{
    // Read a value from the path, and the shared state, into a handler
    extract::{Path, State},
    // Lets a handler read request headers
    http::{HeaderMap, StatusCode},
    // Turns values into HTTP responses
    response::{IntoResponse, Response},
    // Defines routes
    routing::{get, post},
    // Turns a value into a JSON response
    Json, Router,
};
// json! builds JSON values in place
use serde_json::json;
// The places for requests answered at once
use tokio::sync::Semaphore;

// The largest request body a model call may have, as Anthropic's Messages API allows (images and PDFs included)
const MAX_MODEL_REQUEST_BYTES: usize = 32 * 1024 * 1024;

// What every handler can use
pub(crate) struct AppState {
    // The settings read at start-up
    pub(crate) settings: settings::Settings,
    // One HTTP client, reused for every call to OBP-API
    pub(crate) http_client: reqwest::Client,
    // One HTTP client for model calls; a long answer can take many minutes, but not more than an hour
    pub(crate) model_client: reqwest::Client,
    // Redis, for the counters; connections are made when needed
    pub(crate) redis_client: redis::Client,
    // The masking key, which also makes the caller's id Anthropic sees
    pub(crate) user_id_key: String,
    // OBP-API's recent answers about callers, so a token is not checked on every request
    pub(crate) access_cache: caller::AccessCache,
}

// The program starts here; tokio::main runs it on the async runtime
#[tokio::main]
async fn main() -> anyhow::Result<()> {
    // Start the uptime clock for the Telemetry
    monitoring::start();
    // Log one JSON line per event, as the tracing kind of service does; RUST_LOG=debug shows more, the default is info
    tracing_subscriber::fmt()
        // JSON lines, which Senti reads
        .json()
        // The level from RUST_LOG, or info
        .with_env_filter(tracing_subscriber::EnvFilter::try_from_default_env().unwrap_or_else(|_| "info".into()))
        // Each line to standard output, and kept for the monitoring log cache
        .with_writer(monitoring::StdoutAndCache)
        // Use it for the whole program
        .init();
    // "gatey mask": only the masking endpoints, with no OBP-API, Redis or other settings needed
    if std::env::args().nth(1).as_deref() == Some("mask") {
        // GATEY_MASK_BIND if set, else the usual local address
        let mask_bind = std::env::var("GATEY_MASK_BIND").ok().filter(|address| !address.trim().is_empty()).unwrap_or_else(|| masking::DEFAULT_BIND.to_string());
        // GATEY_MASK_KEY if set, else the key file
        let mask_key = std::env::var("GATEY_MASK_KEY").ok().filter(|key| !key.trim().is_empty());
        // Serve them until the program is stopped
        masking::prepare(mask_bind.trim(), mask_key.as_deref()).await?.await?;
        // Stopped normally
        return Ok(());
    }
    // Read the settings, stopping with a clear message if one is missing
    let settings = settings::Settings::from_environment()?;
    // The state the status pages need, built before the settings move into the shared state
    let status_state = status::StatusState::new(&settings);
    // The monitoring endpoints first, on their own loopback listener, so a wrong address stops Gatey before it starts
    if let Some(monitoring_bind) = settings.monitoring_bind.as_deref() {
        // Refused unless it is a loopback address
        let monitoring_listener = monitoring::bind(monitoring_bind).await?;
        // Where they are, for the log
        let monitoring_address = monitoring_listener.local_addr()?;
        // Said once at start-up
        tracing::info!(%monitoring_address, "monitoring endpoints listening (this machine only)");
        // The log cache and Telemetry, and the full status report with its details
        let monitoring_routes = monitoring::router().merge(status::monitoring_router(status_state.clone()));
        // Served alongside Gatey
        tokio::spawn(async move {
            // Served until Gatey stops; a failure is logged, and Gatey carries on without them
            if let Err(error) = axum::serve(monitoring_listener, monitoring_routes).await {
                // Said as an error, so it is seen
                tracing::error!(%error, "monitoring endpoints stopped");
            }
        });
    }
    // The address to listen on: every interface, on the configured port
    let listen_address = format!("0.0.0.0:{}", settings.port);
    // The masking endpoints, on their own loopback listener, when GATEY_MASK_BIND is set
    if let Some(mask_bind) = settings.mask_bind.as_deref() {
        // The listener, ready to serve; refused unless it is a loopback address
        let mask_server = masking::prepare(mask_bind, settings.mask_key.as_deref()).await?;
        // Served alongside Gatey
        tokio::spawn(async move {
            // Served until Gatey stops; a failure is logged
            if let Err(error) = mask_server.await {
                // Said as an error, so it is seen
                tracing::error!(%error, "masking endpoints stopped");
            }
        });
    }
    // Say where Gatey listens and which OBP-API it uses
    tracing::info!("Gatey listening on {listen_address}, using OBP-API at {}", settings.obp_api_host);
    // Redis's address, checked now so a mistake stops Gatey at once (no connection is made yet)
    let redis_client = redis::Client::open(settings.redis_url.as_str())?;
    // Say whether model calls are possible
    tracing::info!("Model calls are {}", if settings.anthropic_api_key.is_some() { "on, through the Anthropic API" } else { "off: GATEY_ANTHROPIC_API_KEY is not set" });
    // The key behind the caller's id Anthropic sees; a bad key stops Gatey now
    let user_id_key = masking::key(settings.mask_key.as_deref())?;
    // Build the shared state
    let state = Arc::new(AppState {
        // The settings
        settings,
        // The key for the caller's id Anthropic sees
        user_id_key,
        // An HTTP client that gives up on OBP-API after 10 seconds
        http_client: obp_api_client()?,
        // A client that gives up if the model provider cannot be reached within 10 seconds, or the call takes over an hour
        model_client: model_client()?,
        // Redis
        redis_client,
        // No answers kept yet
        access_cache: caller::AccessCache::default(),
    });
    // The routes, all under Gatey's own path prefix
    let quick_routes = Router::new()
        // Name and version
        .route("/gatey/v1/root", get(get_root))
        // Who is calling
        .route("/gatey/v1/caller", get(get_caller))
        // Who is calling, and what they may do at one bank
        .route("/gatey/v1/banks/:bank_id/caller", get(get_caller_at_bank))
        // Gatey's Resource Docs
        .route("/gatey/v1/resource-docs", get(get_resource_docs))
        // Gatey's Glossary
        .route("/gatey/v1/glossary", get(get_glossary))
        // Give every handler the shared state
        .with_state(state.clone())
        // Add /alive, /health and /status at the root, where monitoring looks for them
        .merge(status::router(status_state))
        // Each of these must be answered within 30 seconds
        .layer(axum::middleware::from_fn_with_state(guard::REQUEST_TIME_LIMIT, guard::time_limit));
    // Model calls and token counts; each handler reads its body only after checking the caller
    let model_routes = Router::new()
        // A model call that names no bank
        .route("/gatey/v1/messages", post(messages::post_messages))
        // A model call about one bank
        .route("/gatey/v1/banks/:bank_id/messages", post(messages::post_messages_at_bank))
        // Count the input tokens of a request that names no bank, as Anthropic's count_tokens does; the same body size as a model call
        .route("/gatey/v1/messages/count_tokens", post(messages::post_count_tokens))
        // Count the input tokens of a request about one bank
        .route("/gatey/v1/banks/:bank_id/messages/count_tokens", post(messages::post_count_tokens_at_bank))
        // Give every handler the shared state
        .with_state(state)
        // A model call may take minutes before its answer starts
        .layer(axum::middleware::from_fn_with_state(guard::MODEL_CALL_TIME_LIMIT, guard::time_limit));
    // Every route together
    let router = quick_routes
        // With the model routes
        .merge(model_routes)
        // At most 1024 requests at once; any more are refused at once with 503
        .layer(axum::middleware::from_fn_with_state(Arc::new(Semaphore::new(guard::MAX_REQUESTS_AT_ONCE)), guard::shed_load))
        // Time every request by method, route and status, for the Telemetry
        .layer(axum::middleware::from_fn(monitoring::time_request));
    // Open the port
    let listener = tokio::net::TcpListener::bind(&listen_address).await?;
    // Serve requests until the program is stopped
    axum::serve(listener, router).await?;
    // Stopped normally
    Ok(())
}

// The client for OBP-API: gives up after 10 seconds and follows no redirect
fn obp_api_client() -> reqwest::Result<reqwest::Client> {
    // A redirect could send the caller's token somewhere else, so none is followed
    reqwest::Client::builder().timeout(std::time::Duration::from_secs(10)).redirect(reqwest::redirect::Policy::none()).build()
}

// The client for model calls: Gatey's overall time limit, and follows no redirect
fn model_client() -> reqwest::Result<reqwest::Client> {
    // A stalled or slow call cannot hold a place or a connection for ever
    model_client_within(guard::MODEL_CALL_TOTAL_TIME_LIMIT)
}

// A model client that ends any call, its streamed body included, after total
pub(crate) fn model_client_within(total: std::time::Duration) -> reqwest::Result<reqwest::Client> {
    // reqwest keeps x-api-key on a redirect to another host, so none is followed
    reqwest::Client::builder().connect_timeout(std::time::Duration::from_secs(10)).timeout(total).redirect(reqwest::redirect::Policy::none()).build()
}

// GET /gatey/v1/root: Gatey's name and version; OBP-API's address is often internal, so it is not given
async fn get_root() -> Json<serde_json::Value> {
    // Answer with fixed facts
    Json(json!({
        // The short name
        "name": "Gatey",
        // What it is
        "description": "Gatey, the OBP AI Gateway",
        // The version from Cargo.toml
        "version": env!("CARGO_PKG_VERSION"),
    }))
}

// GET /gatey/v1/caller: who Gatey sees calling, and what they may do in requests that name no bank
async fn get_caller(State(state): State<Arc<AppState>>, headers: HeaderMap) -> Response {
    // Answer for SYS, the bank id OBP uses for requests that name no bank
    caller_at_bank(&state, &headers, caller::SYSTEM_BANK_ID).await
}

// GET /gatey/v1/banks/{bank_id}/caller: who Gatey sees calling, and what they may do at this bank
async fn get_caller_at_bank(State(state): State<Arc<AppState>>, Path(bank_id): Path<String>, headers: HeaderMap) -> Response {
    // Answer for the bank in the path
    caller_at_bank(&state, &headers, &bank_id).await
}

// Ask OBP-API about the caller at one bank, and turn the result into an answer
async fn caller_at_bank(state: &AppState, headers: &HeaderMap, bank_id: &str) -> Response {
    // Check the caller, then answer with what OBP-API said or with the error
    match checked_access(state, headers, bank_id).await {
        // Known: answer with the access
        Ok(caller_access) => Json(caller_access).into_response(),
        // Not known: the error answer
        Err(error_answer) => error_answer,
    }
}

// What the caller may do at one bank, from their OBP token; an Err is the answer to give back
pub(crate) async fn checked_access(state: &AppState, headers: &HeaderMap, bank_id: &str) -> Result<caller::Access, Response> {
    // Read the Authorization header, if there is one and it is text
    let authorization_header = headers.get("authorization").and_then(|header_value| header_value.to_str().ok());
    // Take the token out of it, or answer 401
    let token = match caller::bearer_token(authorization_header) {
        // A token was sent
        Ok(token) => token,
        // No usable token
        Err(_) => return Err(error_response(StatusCode::UNAUTHORIZED, errors::NO_TOKEN)),
    };
    // Ask OBP-API what the token's owner may do here, unless it answered for this token moments ago
    match caller::cached_access(&state.access_cache, &state.http_client, &state.settings.obp_api_host, &token, bank_id).await {
        // Known
        Ok(caller_access) => Ok(caller_access),
        // A bank id OBP could not have
        Err(caller::CallerError::InvalidBankId) => Err(error_response(StatusCode::BAD_REQUEST, errors::INVALID_BANK_ID)),
        // OBP-API has no such bank
        Err(caller::CallerError::BankNotFound) => Err(error_response(StatusCode::NOT_FOUND, errors::BANK_NOT_FOUND)),
        // OBP-API refused the token: the caller needs a valid one
        Err(caller::CallerError::Rejected(obp_status)) => {
            // Note OBP-API's status for whoever runs Gatey (never the token itself)
            tracing::info!("OBP-API rejected a token with status {obp_status}");
            // Tell the caller
            Err(error_response(StatusCode::UNAUTHORIZED, errors::TOKEN_REJECTED))
        }
        // No token (already handled above, but kept so every case is covered)
        Err(caller::CallerError::NoToken) => Err(error_response(StatusCode::UNAUTHORIZED, errors::NO_TOKEN)),
        // OBP-API could not be reached: not the caller's fault
        Err(caller::CallerError::ObpApiUnavailable(reason)) => {
            // Log why, for whoever runs Gatey
            tracing::warn!("Could not reach OBP-API to check a caller: {reason}");
            // Tell the caller it is a gateway problem
            Err(error_response(StatusCode::BAD_GATEWAY, errors::OBP_API_UNAVAILABLE))
        }
    }
}

// GET /gatey/v1/resource-docs: Gatey's endpoints, documented in OBP-API's shape
async fn get_resource_docs(State(state): State<Arc<AppState>>) -> Json<serde_json::Value> {
    // Build them with the address callers reach Gatey at
    Json(docs::resource_docs(&state.settings.public_url))
}

// GET /gatey/v1/glossary: Gatey's Glossary items, in OBP-API's shape
async fn get_glossary() -> Json<serde_json::Value> {
    // Build them
    Json(docs::glossary())
}

// An error answer in OBP-API's shape: {"code": 401, "message": "GATEY-10001: ..."}
pub(crate) fn error_response(status: StatusCode, message: &str) -> Response {
    // The status, and a body with the same code and the message
    (status, Json(json!({ "code": status.as_u16(), "message": message }))).into_response()
}

// Tests for the clients and the root
#[cfg(test)]
mod tests {
    // Use the functions above
    use super::*;

    // Neither client follows a redirect, so no token or key goes to another host
    #[tokio::test]
    async fn neither_client_follows_a_redirect() {
        // A fake server whose one path redirects elsewhere
        let fake = Router::new().route("/start", get(|| async { (StatusCode::FOUND, [("location", "http://127.0.0.1:1/elsewhere")]) }));
        // Listen on any free port
        let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.expect("a free port");
        // The fake's address
        let start_url = format!("http://{}/start", listener.local_addr().expect("an address"));
        // Serve the fake in the background
        tokio::spawn(async move { axum::serve(listener, fake).await.expect("the fake serves") });
        // Each client sees the redirect itself, not where it leads
        for client in [obp_api_client().expect("the OBP-API client"), model_client().expect("the model client")] {
            // Ask the fake
            let response = client.get(&start_url).send().await.expect("an answer");
            // The 302 comes back as it is
            assert_eq!(response.status().as_u16(), 302);
        }
    }

    // The root gives no OBP-API address
    #[tokio::test]
    async fn the_root_names_no_obp_api_address() {
        // The root's answer
        let Json(root) = get_root().await;
        // No obp_api_host
        assert!(root.get("obp_api_host").is_none());
        // The version is still there
        assert_eq!(root["version"], env!("CARGO_PKG_VERSION"));
    }
}
