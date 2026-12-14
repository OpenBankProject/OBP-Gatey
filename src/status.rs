// Gatey's own /alive, /health and /status, in the same format as OBP-API's and OBP-Bank-Node's, so the same monitoring (Senti included) works on all of them.
// /alive answers true. /health is liveness: {"status":"ok"} whenever the process answers, touching nothing else.
// /status is readiness: instance details and one check per dependency; HTML by default, JSON when the request accepts application/json, and 503 when an essential check is not ok.
// The public /status names no internal address or error; /monitoring/status, on the loopback monitoring listener, gives them, and the log has them too.
// The essential dependencies are OBP-API, without which Gatey cannot identify a caller or decide anything, and Redis, without which it cannot check a limit.
// The model provider is shown too: disabled when no Anthropic API key is set. It is not called, so /status costs nothing.
// None of the three needs a login, and every answer tells caches not to store it.

// Shared ownership of the state, and the one-time probe client
use std::sync::{Arc, OnceLock};
// The probe timeout, and the time Gatey started
use std::time::{Duration, Instant};

// Reads the shared state into a handler
use axum::extract::State;
// HTTP headers and status codes
use axum::http::{header, HeaderMap, StatusCode};
// Building responses
use axum::response::{IntoResponse, Response};
// GET routes
use axum::routing::get;
// The router these routes live on
use axum::Router;
// The JSON report is built with serde
use serde::Serialize;

// How long a check waits for an answer before calling it a failure
const PROBE_TIMEOUT: Duration = Duration::from_secs(3);
// How long the checks' result is kept, so many hits on /status make one check
const CHECKS_KEPT_FOR: Duration = Duration::from_secs(5);

// What /status needs to know about this run of Gatey
#[derive(Clone)]
pub struct StatusState(Arc<StatusInner>);

// The shared contents of StatusState
struct StatusInner {
    // OBP-API's address
    obp_api_host: String,
    // Where callers reach Gatey
    public_url: String,
    // Identifies this run of Gatey; new on every start
    instance_id: String,
    // When this run started, for the uptime
    started_at: Instant,
    // Redis, for the counters
    redis_client: Option<redis::Client>,
    // Whether an Anthropic API key is set
    anthropic_api_key_set: bool,
    // Where the Anthropic API is
    anthropic_url: String,
    // The last checks' report and when it was made; held while checking, so others wait for it
    last_report: tokio::sync::Mutex<Option<(Instant, StatusReport)>>,
}

// Ways to build a StatusState
impl StatusState {
    // Build the state from the settings
    pub fn new(settings: &crate::settings::Settings) -> Self {
        // Wrap everything in an Arc so cloning the state for each request is cheap
        StatusState(Arc::new(StatusInner {
            // OBP-API to check
            obp_api_host: settings.obp_api_host.clone(),
            // Shown on the page
            public_url: settings.public_url.clone(),
            // A fresh identifier for this run
            instance_id: uuid::Uuid::new_v4().to_string(),
            // Now
            started_at: Instant::now(),
            // Redis; an address that cannot be read shows as a failed check
            redis_client: redis::Client::open(settings.redis_url.as_str()).ok(),
            // Only whether the key is set, never the key
            anthropic_api_key_set: settings.anthropic_api_key.is_some(),
            // The Anthropic address
            anthropic_url: settings.anthropic_url.clone(),
            // Not checked yet
            last_report: tokio::sync::Mutex::new(None),
        }))
    }
}

// The routes for /alive, /health and /status
pub fn router(state: StatusState) -> Router {
    // Start an empty router
    Router::new()
        // true, as OBP-API's AliveCheck answers
        .route("/alive", get(alive))
        // Liveness: the process answers HTTP
        .route("/health", get(health))
        // Readiness: the checks below
        .route("/status", get(status))
        // Every handler above can read the state
        .with_state(state)
}

// The HTTP client for probes, made the first time it is needed
fn probe_client() -> &'static reqwest::Client {
    // Holds the client once it is made
    static CLIENT: OnceLock<reqwest::Client> = OnceLock::new();
    // Make the client on first use, with the probe timeout
    CLIENT.get_or_init(|| reqwest::Client::builder().timeout(PROBE_TIMEOUT).build().expect("the probe HTTP client could not be made"))
}

// GET /alive: true, touching nothing
async fn alive() -> Response {
    // The same body as OBP-API's
    json_response(StatusCode::OK, "true".to_string())
}

// GET /health: {"status":"ok"}, touching nothing
async fn health() -> Response {
    // The same body as OBP-API's
    json_response(StatusCode::OK, r#"{"status":"ok"}"#.to_string())
}

// One check: ok, warn, fail or disabled, and what was seen
#[derive(Clone, Debug, Serialize)]
pub struct Check {
    // How the check went
    pub status: &'static str,
    // What was seen, in words
    pub detail: String,
}

// The essential checks: any that is not ok makes /status answer 503
#[derive(Clone, Debug, Serialize)]
pub struct Checks {
    // OBP-API answers its v5.1.0 root
    pub obp_api: Check,
    // Redis answers PING
    pub redis: Check,
    // Whether model calls are set up; not essential, as Gatey still answers who is calling without them
    pub model_provider: Check,
}

// The whole /status report
#[derive(Clone, Debug, Serialize)]
pub struct StatusReport {
    // ok when every essential check is ok, otherwise degraded
    pub status: &'static str,
    // Which service this is
    pub service: &'static str,
    // The version in Cargo.toml
    pub version: &'static str,
    // This run's identifier
    pub instance_id: String,
    // The commit Gatey was built from
    pub git_commit: &'static str,
    // The branch it was built from
    pub git_branch: &'static str,
    // Whether the working tree had uncommitted changes at build time
    pub git_dirty: bool,
    // When it was built
    pub git_build_time: &'static str,
    // Seconds since this run started
    pub uptime_seconds: u64,
    // Where callers reach Gatey (served_at in its Resource Docs)
    pub public_url: String,
    // The essential checks
    pub checks: Checks,
}

// The full /status report, for the loopback monitoring listener only
pub fn monitoring_router(state: StatusState) -> Router {
    // One GET route
    Router::new().route("/monitoring/status", get(monitoring_status)).with_state(state)
}

// GET /status on the public port: no internal addresses or error text, which go to the log
async fn status(State(state): State<StatusState>, headers: HeaderMap) -> Response {
    // Run every check, then keep the details out of the answer
    let report = public_report(recent_checks(&state).await);
    // As HTML or JSON
    status_answer(&report, &headers)
}

// GET /monitoring/status: the same checks, with every detail
async fn monitoring_status(State(state): State<StatusState>, headers: HeaderMap) -> Response {
    // Run every check and answer with all of it
    status_answer(&recent_checks(&state).await, &headers)
}

// The checks' report, made again only when the last one is older than five seconds
async fn recent_checks(state: &StatusState) -> StatusReport {
    // One check at a time: a hit during a check waits for it and uses its report
    let mut last_report = state.0.last_report.lock().await;
    // A recent report, if there is one
    if let Some((_, report)) = last_report.as_ref().filter(|(checked_at, _)| checked_at.elapsed() < CHECKS_KEPT_FOR) {
        // A copy of it
        let mut report = report.clone();
        // With the uptime now
        report.uptime_seconds = state.0.started_at.elapsed().as_secs();
        // Used
        return report;
    }
    // Check now
    let report = run_checks(state).await;
    // Kept for the next hits
    *last_report = Some((Instant::now(), report.clone()));
    // The new report
    report
}

// The report without anything about Gatey's surroundings; each failure is logged in full
fn public_report(mut report: StatusReport) -> StatusReport {
    // Each check in turn, by name
    for (name, check) in [("OBP-API", &mut report.checks.obp_api), ("Redis", &mut report.checks.redis), ("the model provider", &mut report.checks.model_provider)] {
        // A failure's detail is for whoever runs Gatey
        if check.status == "fail" || check.status == "warn" {
            // Logged in full
            tracing::warn!(detail = %check.detail, "The status check of {name} did not pass");
        }
        // A plain sentence in its place
        check.detail = public_detail(name, check.status);
    }
    // The rest is as other OBP apps show it
    report
}

// What the public /status says about one check, naming no address or error
fn public_detail(name: &str, status: &str) -> String {
    // By how the check went
    match (name, status) {
        // Model calls are set up
        ("the model provider", "ok") => "Model calls are set up.".to_string(),
        // No key, on purpose
        ("the model provider", _) => "Model calls are off, because no Anthropic API key is set.".to_string(),
        // OBP-API or Redis answered
        (_, "ok") => format!("{name} answered."),
        // OBP-API or Redis did not
        _ => format!("Gatey could not reach {name}. The details are in Gatey's log."),
    }
}

// The report as HTML or JSON, with 503 when an essential check is not ok
fn status_answer(report: &StatusReport, headers: &HeaderMap) -> Response {
    // 200 when all essential checks are ok, 503 otherwise, as OBP-API does
    let status_code = if report.status == "ok" { StatusCode::OK } else { StatusCode::SERVICE_UNAVAILABLE };
    // A caller that asks for JSON gets JSON
    if prefers_json(headers) {
        // The report as pretty JSON
        let body = serde_json::to_string_pretty(report).unwrap_or_default();
        // Send it, uncached
        json_response(status_code, body)
    // Everyone else, such as a browser, gets HTML
    } else {
        // The report as an HTML page, uncached
        (status_code, [(header::CONTENT_TYPE, "text/html; charset=utf-8"), (header::CACHE_CONTROL, "no-store")], html(report)).into_response()
    }
}

// Run the checks and build the report
async fn run_checks(state: &StatusState) -> StatusReport {
    // Check OBP-API
    let obp_api = check_obp_api(&state.0.obp_api_host).await;
    // Check Redis
    let redis = check_redis(state.0.redis_client.as_ref()).await;
    // Whether model calls are set up (the provider is not called)
    let model_provider = if state.0.anthropic_api_key_set {
        // A key is set
        Check { status: "ok", detail: format!("Anthropic API at {}", state.0.anthropic_url) }
    } else {
        // No key: model calls answer 503
        Check { status: "disabled", detail: "GATEY_ANTHROPIC_API_KEY is not set".to_string() }
    };
    // The overall status: ok only if OBP-API and Redis are
    let overall = if obp_api.status == "ok" && redis.status == "ok" { "ok" } else { "degraded" };
    // Put the report together
    StatusReport {
        // The overall status
        status: overall,
        // This service
        service: "OBP-Gatey",
        // From Cargo.toml
        version: env!("CARGO_PKG_VERSION"),
        // This run
        instance_id: state.0.instance_id.clone(),
        // Stamped by build.rs
        git_commit: env!("GATEY_GIT_COMMIT"),
        // Stamped by build.rs
        git_branch: env!("GATEY_GIT_BRANCH"),
        // Stamped by build.rs as "true" or "false"
        git_dirty: env!("GATEY_GIT_DIRTY") == "true",
        // Stamped by build.rs
        git_build_time: env!("GATEY_BUILD_TIME"),
        // Whole seconds since start
        uptime_seconds: state.0.started_at.elapsed().as_secs(),
        // Where callers reach Gatey
        public_url: state.0.public_url.clone(),
        // The essential checks
        checks: Checks { obp_api, redis, model_provider },
    }
}

// OBP-API answers its v5.1.0 root, which needs no login
async fn check_obp_api(obp_api_host: &str) -> Check {
    // OBP-API's root
    let url = format!("{obp_api_host}/obp/v5.1.0/root");
    // Ask it
    match probe_client().get(&url).send().await {
        // It answered with a success
        Ok(response) if response.status().is_success() => Check { status: "ok", detail: url },
        // It answered, but not with a success
        Ok(response) => Check { status: "fail", detail: format!("{url} — HTTP {}", response.status().as_u16()) },
        // It did not answer
        Err(error) => Check { status: "fail", detail: format!("{url} — {error}") },
    }
}

// Redis answers PING within the probe timeout
async fn check_redis(redis_client: Option<&redis::Client>) -> Check {
    // An address that could not be read
    let Some(redis_client) = redis_client else {
        // Say so
        return Check { status: "fail", detail: "GATEY_REDIS_URL is not a Redis address".to_string() };
    };
    // Connect and PING, giving up after the probe timeout
    let ping = tokio::time::timeout(PROBE_TIMEOUT, async {
        // Connect
        let mut connection = redis_client.get_multiplexed_tokio_connection().await?;
        // PING
        redis::cmd("PING").query_async::<String>(&mut connection).await
    })
    .await;
    // What happened
    match ping {
        // PONG
        Ok(Ok(_)) => Check { status: "ok", detail: "PING answered".to_string() },
        // Redis refused or failed
        Ok(Err(error)) => Check { status: "fail", detail: error.to_string() },
        // No answer in time
        Err(_) => Check { status: "fail", detail: "no answer within 3 seconds".to_string() },
    }
}

// Whether the request's Accept header lists application/json, as OBP-API's prefersJson does
fn prefers_json(headers: &HeaderMap) -> bool {
    // Look at every Accept header
    headers
        // All of them, not only the first
        .get_all(header::ACCEPT)
        // Each one's value
        .iter()
        // Skip values that are not readable text
        .filter_map(|header_value| header_value.to_str().ok())
        // Split each value into its media ranges
        .flat_map(|header_text| header_text.split(','))
        // Drop any parameters such as ;q=0.9 and compare
        .any(|media_range| media_range.split(';').next().unwrap_or("").trim() == "application/json")
}

// A JSON answer with the given status, which caches must not store
fn json_response(status_code: StatusCode, body: String) -> Response {
    // The body, its type, and no-store
    (status_code, [(header::CONTENT_TYPE, "application/json; charset=utf-8"), (header::CACHE_CONTROL, "no-store")], body).into_response()
}

// Make text safe to put in HTML
fn escape_html(text: &str) -> String {
    // Replace the characters HTML treats specially
    text.replace('&', "&amp;").replace('<', "&lt;").replace('>', "&gt;").replace('"', "&quot;")
}

// A check's status in its colour
fn badge(status: &str) -> String {
    // Green for ok, orange for warn, grey for disabled, red for anything else
    let colour = match status {
        // Fine
        "ok" => "#2e7d32",
        // Worth a look
        "warn" => "#ef6c00",
        // Switched off on purpose
        "disabled" => "#666",
        // A fault
        _ => "#c62828",
    };
    // The coloured status
    format!(r#"<span style="color: {colour}; font-weight: bold;">{}</span>"#, escape_html(status))
}

// One table row for one check
fn check_row(name: &str, check: &Check) -> String {
    // The detail under the status, when there is one
    let detail = if check.detail.is_empty() { String::new() } else { format!(r#"<div style="color: #666; font-size: 0.85em; margin-top: 4px;">{}</div>"#, escape_html(&check.detail)) };
    // The row
    format!("    <tr><th>{name}</th><td>{}{detail}</td></tr>\n", badge(check.status))
}

// The report as an HTML page, laid out like OBP-API's and OBP-Bank-Node's
fn html(report: &StatusReport) -> String {
    // Green heading when ok, red otherwise
    let overall_colour = if report.status == "ok" { "#2e7d32" } else { "#c62828" };
    // A warning when the build came from a working tree with uncommitted changes
    let dirty = if report.git_dirty { r#" <span style="color: #ef6c00; font-weight: bold;">dirty</span><div style="color: #666; font-size: 0.85em; margin-top: 4px;">built from a working tree with uncommitted changes, so this names the last commit, not necessarily what is running</div>"# } else { "" };
    // Fill in the page
    format!(
        // The page template
        r#"<!DOCTYPE html>
<html>
<head>
  <title>Gatey Status</title>
  <style>
    body {{ font-family: sans-serif; max-width: 800px; margin: 40px auto; padding: 0 20px; }}
    h1 {{ color: #333; }}
    h2 {{ color: #555; margin-top: 30px; }}
    table {{ border-collapse: collapse; width: 100%; }}
    th, td {{ padding: 6px 12px; text-align: left; border-bottom: 1px solid #eee; vertical-align: top; }}
    th {{ width: 180px; }}
  </style>
</head>
<body>
  <h1>Gatey Status: <span style="color: {overall_colour};">{status}</span></h1>
  <p>Gatey, the OBP AI Gateway. <a href="/gatey/v1/root">Root</a> · <a href="/gatey/v1/resource-docs">Resource Docs</a> · <a href="/gatey/v1/glossary">Glossary</a></p>

  <h2>Instance</h2>
  <table>
    <tr><th>instance_id</th><td>{instance_id}</td></tr>
    <tr><th>version</th><td>{version}</td></tr>
    <tr><th>git_commit</th><td>{git_commit}{dirty}</td></tr>
    <tr><th>git_branch</th><td>{git_branch}</td></tr>
    <tr><th>git_build_time</th><td>{git_build_time}</td></tr>
    <tr><th>uptime_seconds</th><td>{uptime}</td></tr>
    <tr><th>public_url</th><td>{public_url}</td></tr>
  </table>

  <h2>Checks</h2>
  <table>
{obp_api}{redis}{model_provider}  </table>
</body>
</html>"#,
        // The overall status
        status = escape_html(report.status),
        // This run
        instance_id = escape_html(&report.instance_id),
        // The version
        version = escape_html(report.version),
        // The commit
        git_commit = escape_html(report.git_commit),
        // The branch
        git_branch = escape_html(report.git_branch),
        // The build time
        git_build_time = escape_html(report.git_build_time),
        // The uptime
        uptime = report.uptime_seconds,
        // Where callers reach Gatey
        public_url = escape_html(&report.public_url),
        // The OBP-API row
        obp_api = check_row("obp_api", &report.checks.obp_api),
        // The Redis row
        redis = check_row("redis", &report.checks.redis),
        // The model provider row
        model_provider = check_row("model_provider", &report.checks.model_provider),
    )
}

// Tests for the parts that need no network
#[cfg(test)]
mod tests {
    // Use the functions above
    use super::*;

    // An Accept header listing application/json, with other types and parameters, asks for JSON
    #[test]
    fn accept_json_with_parameters_prefers_json() {
        // Build headers like a client asking for JSON first
        let mut headers = HeaderMap::new();
        // The Accept header
        headers.insert(header::ACCEPT, "text/html;q=0.5, application/json;q=0.9".parse().unwrap());
        // JSON is preferred
        assert!(prefers_json(&headers));
    }

    // A browser's Accept header gets HTML
    #[test]
    fn a_browser_gets_html() {
        // Build headers like a browser's
        let mut headers = HeaderMap::new();
        // The Accept header
        headers.insert(header::ACCEPT, "text/html,application/xhtml+xml".parse().unwrap());
        // JSON is not preferred
        assert!(!prefers_json(&headers));
    }

    // Text put into the page cannot add HTML
    #[test]
    fn html_special_characters_are_escaped() {
        // Escape something that looks like a tag
        assert_eq!(escape_html("<b>\"x\" & y</b>"), "&lt;b&gt;&quot;x&quot; &amp; y&lt;/b&gt;");
    }

    // A state whose OBP-API and Redis cannot be reached, at addresses the tests look for
    fn unreachable_state() -> StatusState {
        // Nothing listens on port 1
        state_with_obp_api_at("http://127.0.0.1:1")
    }

    // A state whose OBP-API is at this address, and whose Redis cannot be reached
    fn state_with_obp_api_at(obp_api_host: &str) -> StatusState {
        // Built by hand, as the settings would
        StatusState(Arc::new(StatusInner {
            // An internal-looking OBP-API
            obp_api_host: obp_api_host.to_string(),
            // Public, so it may be shown
            public_url: "https://gatey.example.com".to_string(),
            // Any id
            instance_id: "test".to_string(),
            // Now
            started_at: Instant::now(),
            // Redis at the same unreachable port
            redis_client: redis::Client::open("redis://127.0.0.1:1").ok(),
            // A key is set
            anthropic_api_key_set: true,
            // An internal-looking model provider
            anthropic_url: "http://anthropic-proxy.internal:8080".to_string(),
            // Not checked yet
            last_report: tokio::sync::Mutex::new(None),
        }))
    }

    // GET a path from a router as JSON, and its body as text
    async fn get_text(app: Router, uri: &str) -> String {
        // Reading the body
        use http_body_util::BodyExt;
        // Sending one request
        use tower::ServiceExt;
        // A request that asks for JSON
        let request = axum::http::Request::get(uri).header(header::ACCEPT, "application/json").body(axum::body::Body::empty()).expect("a request");
        // The router's answer
        let response = app.oneshot(request).await.expect("an answer");
        // Its body, all of it
        let bytes = response.into_body().collect().await.expect("a body").to_bytes();
        // As text
        String::from_utf8_lossy(&bytes).to_string()
    }

    // The public /status keeps the build details but names no internal address or error
    #[tokio::test]
    async fn the_public_status_names_no_internal_address() {
        // The public answer
        let body = get_text(router(unreachable_state()), "/status").await;
        // Neither OBP-API's and Redis's address nor the model provider's
        assert!(!body.contains("127.0.0.1") && !body.contains("anthropic-proxy.internal"), "{body}");
        // No error text from reqwest or Redis
        assert!(!body.to_lowercase().contains("refused"), "{body}");
        // As JSON
        let report: serde_json::Value = serde_json::from_str(&body).expect("JSON");
        // The overall status, version, commit, branch and dirty flag are there
        assert_eq!(report["status"], "degraded");
        // The version
        assert_eq!(report["version"], env!("CARGO_PKG_VERSION"));
        // The build details
        assert!(report["git_commit"].is_string() && report["git_branch"].is_string() && report["git_dirty"].is_boolean());
        // A plain sentence in place of the failure
        assert_eq!(report["checks"]["obp_api"]["detail"], "Gatey could not reach OBP-API. The details are in Gatey's log.");
    }

    // The monitoring /status keeps the details
    #[tokio::test]
    async fn the_monitoring_status_keeps_the_details() {
        // The full answer
        let body = get_text(monitoring_router(unreachable_state()), "/monitoring/status").await;
        // OBP-API's address, in its failure
        assert!(body.contains("http://127.0.0.1:1/obp/v5.1.0/root"), "{body}");
        // And the model provider's
        assert!(body.contains("anthropic-proxy.internal"), "{body}");
    }

    // Two hits on /status within five seconds make one check of OBP-API
    #[tokio::test]
    async fn two_status_hits_make_one_check() {
        // Counting the checks the fake is sent
        use std::sync::atomic::{AtomicUsize, Ordering};
        // The count, shared with the fake
        let checks = Arc::new(AtomicUsize::new(0));
        // The fake's copy
        let counted = checks.clone();
        // A fake OBP-API whose root counts every check
        let fake_obp_api = Router::new().route(
            // OBP-API's root, as the check asks it
            "/obp/v5.1.0/root",
            // Count, and answer
            get(move || async move {
                // One more check
                counted.fetch_add(1, Ordering::SeqCst);
                // Any success will do
                "{}"
            }),
        );
        // Listen on any free port
        let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.expect("a free port");
        // The fake's address
        let fake_host = format!("http://{}", listener.local_addr().expect("an address"));
        // Serve the fake in the background
        tokio::spawn(async move { axum::serve(listener, fake_obp_api).await.expect("the fake serves") });
        // A state whose OBP-API is the fake
        let state = state_with_obp_api_at(&fake_host);
        // Two hits, on the public page and the monitoring page
        get_text(router(state.clone()), "/status").await;
        // The second
        get_text(monitoring_router(state), "/monitoring/status").await;
        // OBP-API was checked once
        assert_eq!(checks.load(Ordering::SeqCst), 1);
    }
}
