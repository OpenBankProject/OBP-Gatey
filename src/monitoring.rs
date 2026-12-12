// Copyright (C) 2026 TESOBE GmbH
// SPDX-License-Identifier: AGPL-3.0-or-later
// Licensed under the GNU Affero General Public License v3 or later: see the LICENSE and NOTICE files.

//! Gatey's log cache and Telemetry, for a monitor such as Senti, in the shape OBP-API and the OBP apps serve them.
//!
//! `GET /monitoring/log-cache/LEVEL` (LEVEL one of trace, debug, info, warning, error, all) returns Gatey's recent log lines, newest first, as `{"entries": [{"level", "message", "timestamp"}]}`. Each message is the JSON line Gatey wrote to its standard output. `GET /monitoring/telemetry` returns how Gatey is running, in the shape of OBP-API's `GET /obp/v7.0.0/management/telemetry`.
//!
//! There is no sign-in, so that a monitor on the same machine can read them without an OBP token, as it reads OBP-Bank-Node. So the endpoints have a listener of their own, which binds only to a loopback address (`GATEY_MONITORING_BIND`, for example `127.0.0.1:8096`), never to Gatey's public port: only programs on the same machine can read them. Like OBP-API's Telemetry, nothing here records who made a call.

// Ordered lists of lines, and the timers by name and tags.
use std::collections::{HashMap, VecDeque};
// Writing each log line to standard output as well as keeping it.
use std::io::{self, Write};
// The address the monitoring listener binds to.
use std::net::SocketAddr;
// One store for the whole process, behind a lock.
use std::sync::{Mutex, OnceLock};
// How long requests take, and how long Gatey has been up.
use std::time::Instant;

// Errors with a sentence saying what was being done.
use anyhow::Context;
// The parts of a request the endpoints and the timing read.
use axum::extract::{MatchedPath, Path, Query, Request};
// Status codes for the answers.
use axum::http::StatusCode;
// The next step after the timing middleware.
use axum::middleware::Next;
// Turning answers into HTTP responses.
use axum::response::{IntoResponse, Response};
// GET routes.
use axum::routing::get;
// JSON answers and the router.
use axum::{Json, Router};
// Reading the query parameters.
use serde::Deserialize;
// Building the JSON answers.
use serde_json::{json, Value};
// The level of each log event.
use tracing::{Level, Metadata};
// Where the log formatter writes each line.
use tracing_subscriber::fmt::MakeWriter;

/// The log cache's levels, lowest first, as OBP-API names them.
const LOG_LEVELS: [&str; 5] = ["trace", "debug", "info", "warning", "error"];
/// How many lines are kept per level; the oldest go first.
const MAX_PER_LEVEL: usize = 1000;
/// Longer lines are cut to this many bytes.
const MAX_MESSAGE_LENGTH: usize = 4000;
/// The name each meter of Gatey starts with.
const METER_PREFIX: &str = "gatey";

/// One kept log line.
#[derive(Clone)]
struct Entry {
    // Its level, in capitals, as OBP-API's log cache says it.
    level: &'static str,
    // The line, as Gatey wrote it.
    message: String,
    // When it was kept, in milliseconds since 1970.
    timestamp: i64,
}

/// One timer: how many times something happened, and how long it took.
struct Timer {
    // How many were timed.
    count: u64,
    // Their total time, in seconds.
    total: f64,
    // The longest, in seconds.
    max: f64,
}

/// A timer's name and tags, which tell timers apart.
type TimerKey = (String, Vec<(String, String)>);

/// Everything the endpoints serve, kept as Gatey runs.
struct Monitor {
    // The kept lines of each level, newest first, in the order of LOG_LEVELS.
    by_level: [VecDeque<Entry>; 5],
    // The kept lines of every level together, newest first.
    every_level: VecDeque<Entry>,
    // The timers.
    timers: HashMap<TimerKey, Timer>,
}

/// The one store of the process.
fn monitor() -> &'static Mutex<Monitor> {
    // Made the first time it is needed.
    static MONITOR: OnceLock<Mutex<Monitor>> = OnceLock::new();
    // Empty to start with.
    MONITOR.get_or_init(|| {
        // No lines and no timers yet.
        Mutex::new(Monitor {
            // An empty list for each level.
            by_level: Default::default(),
            // No lines of any level.
            every_level: VecDeque::new(),
            // No timers.
            timers: HashMap::new(),
        })
    })
}

/// When Gatey started, and the id this run of it has in the Telemetry.
fn started() -> &'static (Instant, String) {
    // Set when `start` is called, at the very beginning of main.
    static STARTED: OnceLock<(Instant, String)> = OnceLock::new();
    // Now, and a new id like OBP-API's api_instance_id.
    STARTED.get_or_init(|| (Instant::now(), format!("obp-gatey_{}", uuid::Uuid::new_v4())))
}

/// Start the clock for the uptime. Call it first thing in main.
pub fn start() {
    // Setting it is all that is needed.
    started();
}

/// Where in LOG_LEVELS a tracing level goes.
fn level_index(level: &Level) -> usize {
    // tracing's five levels match OBP-API's five, with WARN named warning.
    match *level {
        // The lowest.
        Level::TRACE => 0,
        // Detail for developers.
        Level::DEBUG => 1,
        // Normal running.
        Level::INFO => 2,
        // Something to look at.
        Level::WARN => 3,
        // Something failed.
        Level::ERROR => 4,
    }
}

/// Keep one line at one level (an index into LOG_LEVELS).
fn record_line(level_index: usize, line: &str) {
    // The level's name in capitals, as OBP-API's log cache gives it.
    let level: &'static str = ["TRACE", "DEBUG", "INFO", "WARNING", "ERROR"][level_index];
    // Without the newline the formatter ends each line with.
    let mut message = line.trim_end().to_string();
    // Cut a very long line, at a character boundary.
    if message.len() > MAX_MESSAGE_LENGTH {
        // The last boundary at or before the limit.
        let mut cut = MAX_MESSAGE_LENGTH;
        // Step back until the cut falls between characters.
        while !message.is_char_boundary(cut) {
            // One byte back.
            cut -= 1;
        }
        // Drop the rest.
        message.truncate(cut);
    }
    // The line with its level and time.
    let entry = Entry { level, message, timestamp: chrono::Utc::now().timestamp_millis() };
    // A poisoned lock (a panic while it was held) still holds good lines.
    let mut kept = monitor().lock().unwrap_or_else(|poisoned| poisoned.into_inner());
    // Newest first in the level's own list.
    kept.by_level[level_index].push_front(entry.clone());
    // Drop the oldest when the level's list is full.
    kept.by_level[level_index].truncate(MAX_PER_LEVEL);
    // Newest first in the list of every level.
    kept.every_level.push_front(entry);
    // That list holds as many as all the levels' lists together.
    kept.every_level.truncate(MAX_PER_LEVEL * LOG_LEVELS.len());
}

/// Where the log formatter writes: standard output, as before, and the log cache.
#[derive(Clone, Copy, Default)]
pub struct StdoutAndCache;

/// Writes one log line to standard output, and keeps it when it is dropped.
pub struct LineWriter {
    // The line's level (an index into LOG_LEVELS), or None for output with no level, which is not kept.
    level_index: Option<usize>,
    // The bytes of the line written so far.
    line: Vec<u8>,
}

impl Write for LineWriter {
    fn write(&mut self, bytes: &[u8]) -> io::Result<usize> {
        // Standard output first, as Gatey always wrote.
        let written = io::stdout().write(bytes)?;
        // Keep the same bytes, when the line is to be kept.
        if self.level_index.is_some() {
            // Only what reached standard output, so a retried write is not kept twice.
            self.line.extend_from_slice(&bytes[..written]);
        }
        // How much was written.
        Ok(written)
    }

    fn flush(&mut self) -> io::Result<()> {
        // Nothing is held back here; standard output is flushed.
        io::stdout().flush()
    }
}

impl Drop for LineWriter {
    fn drop(&mut self) {
        // The formatter drops the writer when the line is written: keep it then.
        if let Some(level_index) = self.level_index {
            // Nothing to keep if nothing was written.
            if !self.line.is_empty() {
                // The line as text; anything not UTF-8 becomes a replacement character.
                record_line(level_index, &String::from_utf8_lossy(&self.line));
            }
        }
    }
}

impl<'a> MakeWriter<'a> for StdoutAndCache {
    // Each line gets its own writer.
    type Writer = LineWriter;

    fn make_writer(&'a self) -> Self::Writer {
        // Output with no event behind it: written, not kept.
        LineWriter { level_index: None, line: Vec::new() }
    }

    fn make_writer_for(&'a self, meta: &Metadata<'_>) -> Self::Writer {
        // An event's line: written and kept at its level.
        LineWriter { level_index: Some(level_index(meta.level())), line: Vec::new() }
    }
}

/// Count one timed event under its name and tags.
pub fn record_timing(name: &str, tags: Vec<(String, String)>, seconds: f64) {
    // A poisoned lock still holds good timers.
    let mut kept = monitor().lock().unwrap_or_else(|poisoned| poisoned.into_inner());
    // The timer for this name and these tags, new if there is none yet.
    let timer = kept.timers.entry((name.to_string(), tags)).or_insert(Timer { count: 0, total: 0.0, max: 0.0 });
    // One more.
    timer.count += 1;
    // Its time added to the total.
    timer.total += seconds;
    // The longest so far.
    timer.max = timer.max.max(seconds);
}

/// Middleware timing every request by method, route and status class, until its response is ready.
pub async fn time_request(request: Request, next: Next) -> Response {
    // GET, POST and so on.
    let method = request.method().to_string();
    // The route's template, so ids in paths do not each become a timer.
    let route = request
        // Set by the router once it has matched a route.
        .extensions()
        // The matched path, if any route matched.
        .get::<MatchedPath>()
        // As text.
        .map(|matched| matched.as_str().to_string())
        // No route matched.
        .unwrap_or_else(|| "unmatched".into());
    // The clock starts.
    let began = Instant::now();
    // The request is answered.
    let response = next.run(request).await;
    // 2xx, 4xx and so on.
    let status = format!("{}xx", response.status().as_u16() / 100);
    // The tags of this request's timer.
    let tags = vec![("method".into(), method), ("route".into(), route), ("status".into(), status)];
    // Counted, with how long it took.
    record_timing(&format!("{METER_PREFIX}.http.requests"), tags, began.elapsed().as_secs_f64());
    // The answer goes back unchanged.
    response
}

/// The kept lines of one level, or of every level ("all"), newest first.
fn log_tail(level: &str, limit: Option<usize>, offset: Option<usize>) -> Value {
    // A poisoned lock still holds good lines.
    let kept = monitor().lock().unwrap_or_else(|poisoned| poisoned.into_inner());
    // The list asked for.
    let lines = match LOG_LEVELS.iter().position(|known| *known == level) {
        // One level's own list.
        Some(index) => &kept.by_level[index],
        // Every level's.
        None => &kept.every_level,
    };
    // The lines from the offset on, at most `limit` of them.
    let entries: Vec<Value> = lines
        // Newest first.
        .iter()
        // Past the offset.
        .skip(offset.unwrap_or(0))
        // No more than the limit.
        .take(limit.unwrap_or(usize::MAX))
        // In OBP-API's shape.
        .map(|entry| json!({"level": entry.level, "message": entry.message, "timestamp": entry.timestamp}))
        // As a list.
        .collect();
    // Under "entries", as OBP-API answers.
    json!({ "entries": entries })
}

/// Gatey's resident memory in bytes, where Linux's /proc says it.
fn rss_bytes() -> Option<u64> {
    // The process's status, as text.
    let status = std::fs::read_to_string("/proc/self/status").ok()?;
    // The line such as "VmRSS:   123456 kB".
    let line = status.lines().find(|line| line.starts_with("VmRSS:"))?;
    // The number in it, in kilobytes.
    let kilobytes: u64 = line.split_whitespace().nth(1)?.parse().ok()?;
    // In bytes.
    Some(kilobytes * 1024)
}

/// How Gatey is running, in the shape of OBP-API's Telemetry; only the meters whose names start with `name_prefix`, when given.
fn telemetry_report(name_prefix: Option<&str>) -> Value {
    // When Gatey started, and this run's id.
    let (began, instance_id) = started();
    // The meters, built while the lock is held.
    let mut meters: Vec<Value> = {
        // A poisoned lock still holds good timers.
        let kept = monitor().lock().unwrap_or_else(|poisoned| poisoned.into_inner());
        // Each timer as a meter.
        kept.timers
            // With its name and tags.
            .iter()
            // In OBP-API's shape.
            .map(|((name, tags), timer)| {
                // The tags as a JSON object.
                let tags: serde_json::Map<String, Value> =
                    // Each tag's name and value.
                    tags.iter().map(|(key, value)| (key.clone(), Value::from(value.clone()))).collect();
                // One timer meter.
                json!({"name": name, "type": "timer", "base_unit": "seconds", "tags": tags,
                       "measurements": {"count": timer.count, "total_time": timer.total, "max": timer.max}})
            })
            // As a list.
            .collect()
    };
    // How long Gatey has been up.
    meters.push(json!({"name": "process.uptime", "type": "gauge", "base_unit": "seconds", "tags": {},
                       "measurements": {"value": began.elapsed().as_secs_f64()}}));
    // Its memory, where it can be read.
    if let Some(rss) = rss_bytes() {
        // One gauge, in bytes.
        meters.push(json!({"name": "process.memory.rss", "type": "gauge", "base_unit": "bytes", "tags": {},
                           "measurements": {"value": rss}}));
    }
    // Only the meters asked for.
    meters.retain(|meter| name_prefix.is_none_or(|prefix| meter["name"].as_str().unwrap_or("").starts_with(prefix)));
    // In the same order every time: by name, then tags.
    meters.sort_by_key(|meter| format!("{}{}", meter["name"], meter["tags"]));
    // The commit the build script stamped, or none when git was not there.
    let git_commit = match env!("GATEY_GIT_COMMIT") {
        // Built without git.
        "unknown" => "",
        // The commit.
        commit => commit,
    };
    // OBP-API's Telemetry shape.
    json!({"api_instance_id": instance_id, "git_commit": git_commit, "meters": meters})
}

/// The query parameters of the log cache.
#[derive(Deserialize)]
struct Page {
    // At most this many lines.
    limit: Option<usize>,
    // Skip this many first.
    offset: Option<usize>,
}

/// GET /monitoring/log-cache/{level}
async fn log_cache(Path(level): Path<String>, Query(page): Query<Page>) -> Response {
    // Only OBP-API's levels, and all.
    if level != "all" && !LOG_LEVELS.contains(&level.as_str()) {
        // Not a level the cache has.
        return (StatusCode::NOT_FOUND, Json(json!({"error": format!("Unknown log level: {level}")}))).into_response();
    }
    // The lines asked for.
    Json(log_tail(&level, page.limit, page.offset)).into_response()
}

/// The query parameters of the Telemetry.
#[derive(Deserialize)]
struct Prefix {
    // Only meters whose names start with this.
    name_prefix: Option<String>,
}

/// GET /monitoring/telemetry
async fn telemetry(Query(prefix): Query<Prefix>) -> Json<Value> {
    // The report, filtered when asked.
    Json(telemetry_report(prefix.name_prefix.as_deref()))
}

/// The monitoring endpoints, for their own listener.
pub fn router() -> Router {
    // Two GET routes, nothing else.
    Router::new()
        // The log cache, one level or all.
        .route("/monitoring/log-cache/:level", get(log_cache))
        // The Telemetry.
        .route("/monitoring/telemetry", get(telemetry))
}

/// Bind the monitoring listener, refusing any address but a loopback one: the endpoints have no sign-in.
pub async fn bind(address: &str) -> anyhow::Result<tokio::net::TcpListener> {
    // The address from GATEY_MONITORING_BIND, such as 127.0.0.1:8096.
    let addr: SocketAddr = address.parse().with_context(|| format!("invalid GATEY_MONITORING_BIND: {address}"))?;
    // Only this machine may read the endpoints.
    if !addr.ip().is_loopback() {
        // Say why, and what to give instead.
        anyhow::bail!(
            "GATEY_MONITORING_BIND must be a loopback address such as 127.0.0.1:8096, not {addr}: the monitoring endpoints have no sign-in, so only programs on this machine may read them"
        );
    }
    // The listener.
    tokio::net::TcpListener::bind(addr).await.with_context(|| format!("failed to bind GATEY_MONITORING_BIND {addr}"))
}

#[cfg(test)]
mod tests {
    // The functions under test.
    use super::*;
    // Building requests for the router.
    use axum::body::Body;
    // Reading a response's body.
    use http_body_util::BodyExt;
    // Sending one request to a router.
    use tower::ServiceExt;

    /// GET a path from a router, and its status and JSON body.
    async fn get_json(app: Router, uri: &str) -> (StatusCode, Value) {
        // A GET request with no body.
        let request = axum::http::Request::get(uri).body(Body::empty()).unwrap();
        // The router's answer.
        let response = app.oneshot(request).await.unwrap();
        // Its status.
        let status = response.status();
        // Its body, all of it.
        let bytes = response.into_body().collect().await.unwrap().to_bytes();
        // As JSON.
        (status, serde_json::from_slice(&bytes).unwrap())
    }

    #[test]
    fn a_line_written_through_the_writer_is_kept_at_its_level_newest_first() {
        // A writer for a warning, as the formatter makes one.
        let mut writer = LineWriter { level_index: Some(level_index(&Level::WARN)), line: Vec::new() };
        // A line, written in two parts as a formatter may.
        writer.write_all(b"{\"level\":\"WARN\",\"fields\":{\"message\":\"first-test-line\"}}").unwrap();
        // Its end.
        writer.write_all(b"\n").unwrap();
        // Dropping it keeps the line.
        drop(writer);
        // A second warning.
        record_line(3, "second-test-line\n");
        // The warnings now kept.
        let warnings = log_tail("warning", None, None);
        // Their messages, newest first.
        let messages: Vec<&str> = warnings["entries"].as_array().unwrap().iter().map(|e| e["message"].as_str().unwrap()).collect();
        // The second comes before the first, without its newline.
        let second = messages.iter().position(|m| *m == "second-test-line").unwrap();
        // The first, whole and without its newline.
        let first = messages.iter().position(|m| m.contains("first-test-line")).unwrap();
        // Newest first.
        assert!(second < first);
        // Kept at its level, in capitals.
        assert_eq!(warnings["entries"][second]["level"], "WARNING");
        // Also among every level's lines.
        let every = log_tail("all", None, None);
        // Found there.
        assert!(every["entries"].as_array().unwrap().iter().any(|e| e["message"] == "second-test-line"));
        // But not among the errors.
        assert!(!log_tail("error", None, None)["entries"].as_array().unwrap().iter().any(|e| e["message"] == "second-test-line"));
    }

    #[test]
    fn output_with_no_level_is_not_kept() {
        // A writer made without an event.
        let mut writer = StdoutAndCache.make_writer();
        // Some output.
        writer.write_all(b"no-level-test-line\n").unwrap();
        // Dropped.
        drop(writer);
        // Not among any level's lines.
        assert!(!log_tail("all", None, None)["entries"].as_array().unwrap().iter().any(|e| e["message"] == "no-level-test-line"));
    }

    #[test]
    fn a_long_line_is_cut() {
        // Longer than the limit, with a two-byte character at the cut.
        let long = format!("long-test-line {}", "é".repeat(MAX_MESSAGE_LENGTH));
        // Kept as an error.
        record_line(4, &long);
        // The newest error.
        let kept = log_tail("error", Some(1), None);
        // Cut to the limit or just under, at a character boundary.
        assert!(kept["entries"][0]["message"].as_str().unwrap().len() <= MAX_MESSAGE_LENGTH);
    }

    #[tokio::test]
    async fn the_log_cache_endpoint_answers_known_levels_and_refuses_others() {
        // A line to find.
        record_line(2, "endpoint-test-line");
        // The newest info line, through the endpoint.
        let (status, body) = get_json(router(), "/monitoring/log-cache/info?limit=1").await;
        // Answered.
        assert_eq!(status, StatusCode::OK);
        // One line, and it has the shape OBP-API gives.
        assert_eq!(body["entries"].as_array().unwrap().len(), 1);
        // With a level and a time.
        assert!(body["entries"][0]["level"].is_string() && body["entries"][0]["timestamp"].is_i64());
        // A level the cache does not have.
        let (status, body) = get_json(router(), "/monitoring/log-cache/loud").await;
        // Not found, with a reason.
        assert_eq!(status, StatusCode::NOT_FOUND);
        // Naming the level.
        assert_eq!(body["error"], "Unknown log level: loud");
    }

    #[tokio::test]
    async fn the_telemetry_counts_requests_by_route_and_says_the_uptime() {
        // A router timed as Gatey's is.
        let app = Router::new()
            // A route with an id in its path.
            .route("/things/:thing_id", get(|| async { "ok" }))
            // Timed.
            .layer(axum::middleware::from_fn(time_request));
        // One request to it.
        let request = axum::http::Request::get("/things/abc").body(Body::empty()).unwrap();
        // Answered.
        app.oneshot(request).await.unwrap();
        // The Telemetry.
        let (status, body) = get_json(router(), "/monitoring/telemetry").await;
        // Answered.
        assert_eq!(status, StatusCode::OK);
        // This run's id.
        assert!(body["api_instance_id"].as_str().unwrap().starts_with("obp-gatey_"));
        // The request's timer, under the route's template rather than the id.
        let timer = body["meters"].as_array().unwrap().iter()
            // The request timer for that route.
            .find(|m| m["name"] == "gatey.http.requests" && m["tags"]["route"] == "/things/:thing_id")
            // There is one.
            .expect("a timer for the route");
        // Its other tags.
        assert_eq!((timer["tags"]["method"].as_str(), timer["tags"]["status"].as_str()), (Some("GET"), Some("2xx")));
        // Counted at least once.
        assert!(timer["measurements"]["count"].as_u64().unwrap() >= 1);
        // The uptime is a gauge.
        assert!(body["meters"].as_array().unwrap().iter().any(|m| m["name"] == "process.uptime"));
        // Filtered by name.
        let (_, only_process) = get_json(router(), "/monitoring/telemetry?name_prefix=process.").await;
        // Only process meters.
        assert!(only_process["meters"].as_array().unwrap().iter().all(|m| m["name"].as_str().unwrap().starts_with("process.")));
    }

    #[tokio::test]
    async fn the_listener_binds_only_to_a_loopback_address() {
        // Any address on the network.
        let refused = bind("0.0.0.0:0").await.unwrap_err().to_string();
        // Refused, saying why.
        assert!(refused.contains("loopback"));
        // Localhost, on any free port.
        assert!(bind("127.0.0.1:0").await.is_ok());
        // Not an address at all.
        assert!(bind("nowhere").await.is_err());
    }
}
