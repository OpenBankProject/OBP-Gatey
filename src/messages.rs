// Model calls: POST /gatey/v1/messages and POST /gatey/v1/banks/{bank_id}/messages, and token counts: POST /gatey/v1/messages/count_tokens and POST /gatey/v1/banks/{bank_id}/messages/count_tokens.
// The body is a request for Anthropic's Messages API, passed on with Gatey's own Anthropic API key. The caller's OBP token never leaves Gatey.
// A model call's metadata.user_id is always Gatey's keyed hash of the caller's consumer_id, so Anthropic can tell callers apart.
// Before the call Gatey asks OBP-API whether the caller may use Gatey at that bank, and checks the limits that apply to the model asked for.
// After the call it adds the tokens Anthropic reports to the counters. A streamed answer is passed on as it arrives, and its tokens are read from the stream.
// A token count calls no model and costs nothing, so it needs CanUseGatey but checks and counts no limit.

// Shared ownership of the state
use std::sync::Arc;
// Polling a stream by hand: pinning it in memory
use std::pin::Pin;
// The waker and the result of each poll
use std::task::{Context, Poll};

// axum: reading the request and building the answer
use axum::{
    // The answer's body, which can be a stream
    body::Body,
    // The bank in the path, and the shared state
    extract::{Path, State},
    // Headers and status codes
    http::{header, HeaderMap, HeaderValue, StatusCode},
    // Turning values into answers
    response::{IntoResponse, Response},
};
// The request body as raw bytes
use bytes::Bytes;
// The time now, for the counters' periods
use chrono::Utc;
// Streams of bytes
use futures_util::Stream;
// JSON values
use serde_json::Value;

// What the caller may do, Gatey's errors, and reading a body within limits
use crate::{caller, errors, guard, limits};
// The shared state and the access check
use crate::{checked_access, error_response, AppState};

// The tokens of one answer, as Anthropic reports them; all of them count towards a token limit
#[derive(Clone, Copy, Debug, Default, PartialEq)]
pub struct Usage {
    // Tokens read from the request that were not cached
    input_tokens: i64,
    // Tokens written to the prompt cache
    cache_creation_input_tokens: i64,
    // Tokens read from the prompt cache
    cache_read_input_tokens: i64,
    // Tokens written in the answer
    output_tokens: i64,
}

// Ways to read and total the tokens
impl Usage {
    // Take the fields present in an Anthropic usage object, leaving the others as they were (a stream reports them in several events)
    fn update_from(&mut self, usage: &Value) {
        // Each field, if present
        if let Some(tokens) = usage.get("input_tokens").and_then(Value::as_i64) {
            // Take it
            self.input_tokens = tokens;
        }
        // Tokens written to the cache, if present
        if let Some(tokens) = usage.get("cache_creation_input_tokens").and_then(Value::as_i64) {
            // Take it
            self.cache_creation_input_tokens = tokens;
        }
        // Tokens read from the cache, if present
        if let Some(tokens) = usage.get("cache_read_input_tokens").and_then(Value::as_i64) {
            // Take it
            self.cache_read_input_tokens = tokens;
        }
        // Output tokens, if present; in a stream each report is the total so far
        if let Some(tokens) = usage.get("output_tokens").and_then(Value::as_i64) {
            // Take it
            self.output_tokens = tokens;
        }
    }

    // All the tokens together
    pub fn total(&self) -> i64 {
        // Input, cache and output
        self.input_tokens + self.cache_creation_input_tokens + self.cache_read_input_tokens + self.output_tokens
    }
}

// Reads the tokens out of a streamed answer (Server-Sent Events) as its bytes go past, without changing them
#[derive(Default)]
pub struct StreamUsageReader {
    // Bytes of a line that has not ended yet
    partial_line: Vec<u8>,
    // The tokens seen so far
    usage: Usage,
}

// Feeding bytes to the reader
impl StreamUsageReader {
    // Read every complete line in these bytes, and keep the rest for next time
    pub fn feed(&mut self, chunk: &[u8]) {
        // Add the new bytes to what was left over
        self.partial_line.extend_from_slice(chunk);
        // Take out each complete line
        while let Some(newline_at) = self.partial_line.iter().position(|byte| *byte == b'\n') {
            // The line, with its newline
            let line: Vec<u8> = self.partial_line.drain(..=newline_at).collect();
            // Read it
            self.read_line(&line);
        }
    }

    // Read one line: only "data:" lines of message_start and message_delta events carry usage
    fn read_line(&mut self, line: &[u8]) {
        // The line as text; a line that is not text carries nothing Gatey needs
        let Ok(text) = std::str::from_utf8(line) else { return };
        // Only data lines carry JSON
        let Some(data) = text.trim_end().strip_prefix("data:") else { return };
        // Parse the JSON; anything else is ignored
        let Ok(event) = serde_json::from_str::<Value>(data.trim()) else { return };
        // The event's type
        match event.get("type").and_then(Value::as_str) {
            // The first event: the usage is inside the message
            Some("message_start") => {
                // Take the message's usage, if any
                if let Some(usage) = event.get("message").and_then(|message| message.get("usage")) {
                    // Note it
                    self.usage.update_from(usage);
                }
            }
            // Later events: the usage is at the top
            Some("message_delta") => {
                // Take the usage, if any
                if let Some(usage) = event.get("usage") {
                    // Note it
                    self.usage.update_from(usage);
                }
            }
            // Other events carry no usage
            _ => {}
        }
    }

    // The tokens seen so far
    pub fn usage(&self) -> Usage {
        // A copy
        self.usage
    }
}

// What must happen when a request's answer is over: add its tokens, and give back the stream places it took
struct Settlement {
    // Gatey's Redis
    redis_client: redis::Client,
    // The limits that applied to the request
    limits: Vec<caller::Limit>,
    // The stream places taken, if the answer was streamed
    stream_keys: Vec<String>,
    // Who called, for the log
    consumer_id: String,
    // Which bank, for the log
    bank_id: String,
    // Which model, for the log
    model: String,
}

// Settling up
impl Settlement {
    // Add the tokens and give back the stream places
    async fn settle(self, usage: Usage) {
        // Note the call for whoever runs Gatey: who, where, which model and how many tokens (never a token or key)
        tracing::info!(consumer_id = %self.consumer_id, bank_id = %self.bank_id, model = %self.model, tokens = usage.total(), "model call finished");
        // Reach Redis
        match self.redis_client.get_multiplexed_tokio_connection().await {
            // Reached
            Ok(mut connection) => {
                // Add the tokens
                if let Err(error) = limits::record(&mut connection, &self.limits, usage.total(), Utc::now()).await {
                    // The tokens could not be counted; note it
                    tracing::warn!("Could not add a model call's tokens to the counters: {error:?}");
                }
                // Give back the stream places
                limits::end_stream(&mut connection, &self.stream_keys).await;
            }
            // Not reached: the counters miss this call, which is noted
            Err(error) => tracing::warn!("Could not reach Redis to count a model call: {error}"),
        }
    }
}

// A streamed answer, passed on unchanged, whose tokens are counted when it ends or when the caller goes away
struct CountedStream {
    // Anthropic's answer, as it arrives
    inner: Pin<Box<dyn Stream<Item = Result<Bytes, reqwest::Error>> + Send>>,
    // Reads the tokens as the bytes pass
    reader: StreamUsageReader,
    // What to do at the end; taken when it is done
    settlement: Option<Settlement>,
}

// Passing the bytes on
impl Stream for CountedStream {
    // The same items as Anthropic's stream
    type Item = Result<Bytes, reqwest::Error>;

    // Take the next piece from Anthropic, read it, and pass it on
    fn poll_next(mut self: Pin<&mut Self>, context: &mut Context<'_>) -> Poll<Option<Self::Item>> {
        // Ask Anthropic's stream for the next piece
        let next = self.inner.as_mut().poll_next(context);
        // A piece of the answer
        if let Poll::Ready(Some(Ok(chunk))) = &next {
            // Read its tokens
            self.reader.feed(chunk);
        }
        // Pass on whatever came
        next
    }
}

// The end of a stream, however it ends
impl Drop for CountedStream {
    // Settle up once
    fn drop(&mut self) {
        // Only if not settled yet
        if let Some(settlement) = self.settlement.take() {
            // The tokens seen
            let usage = self.reader.usage();
            // Settle in the background: drop cannot wait
            tokio::spawn(settlement.settle(usage));
        }
    }
}

// POST /gatey/v1/messages: a model call that names no bank, checked at SYS
pub async fn post_messages(State(state): State<Arc<AppState>>, headers: HeaderMap, body: Body) -> Response {
    // The same as at a bank, for SYS
    messages_at_bank(&state, &headers, caller::SYSTEM_BANK_ID, body).await
}

// POST /gatey/v1/banks/{bank_id}/messages: a model call about one bank
pub async fn post_messages_at_bank(State(state): State<Arc<AppState>>, Path(bank_id): Path<String>, headers: HeaderMap, body: Body) -> Response {
    // Check and make the call for this bank
    messages_at_bank(&state, &headers, &bank_id, body).await
}

// Check the caller and the limits, make the call, and count its tokens
async fn messages_at_bank(state: &AppState, headers: &HeaderMap, bank_id: &str, body: Body) -> Response {
    // Who is calling and what they may do here; an answer is an error to give back as it is
    let access = match checked_access(state, headers, bank_id).await {
        // Known
        Ok(access) => access,
        // Not known: give back the error
        Err(error_answer) => return error_answer,
    };
    // The Role CanUseGatey is needed here
    if !access.can_use_gatey {
        // Refuse
        return error_response(StatusCode::FORBIDDEN, errors::CANNOT_USE_GATEY);
    }
    // Gatey's Anthropic key, or no model calls at all
    let Some(anthropic_api_key) = state.settings.anthropic_api_key.as_deref() else {
        // Say the operator has not set it up
        return error_response(StatusCode::SERVICE_UNAVAILABLE, errors::MODELS_NOT_SET_UP);
    };
    // Read the body only now the caller is known, within the size and time limits
    let body = match guard::read_body(headers, body, crate::MAX_MODEL_REQUEST_BYTES, guard::BODY_READ_TIME_LIMIT).await {
        // Read
        Ok(body) => body,
        // Too large, too slow or broken
        Err(error_answer) => return error_answer,
    };
    // The request as JSON, to read its model and whether it streams
    let Ok(mut request) = serde_json::from_slice::<Value>(&body) else {
        // Not JSON
        return error_response(StatusCode::BAD_REQUEST, errors::INVALID_REQUEST_BODY);
    };
    // The model asked for
    let Some(model) = request.get("model").and_then(Value::as_str).map(str::to_string) else {
        // No model
        return error_response(StatusCode::BAD_REQUEST, errors::INVALID_REQUEST_BODY);
    };
    // Tell Anthropic which caller this is, whatever the caller sent as its id
    set_anthropic_user_id(&mut request, crate::masking::anthropic_user_id(&state.user_id_key, &access.consumer_id).as_deref());
    // The body sent on is the request as Gatey changed it
    let Ok(body) = serde_json::to_vec(&request).map(Bytes::from) else {
        // It cannot be written back as JSON
        return error_response(StatusCode::BAD_REQUEST, errors::INVALID_REQUEST_BODY);
    };
    // Whether the answer is to be streamed
    let streamed = request.get("stream").and_then(Value::as_bool).unwrap_or(false);
    // The limits that apply to this model
    let applying: Vec<caller::Limit> = access.limits.iter().filter(|limit| limits::applies_to_model(limit, &model)).cloned().collect();

    // Reach Redis; without it no limit can be checked, so the call is refused
    let mut connection = match state.redis_client.get_multiplexed_tokio_connection().await {
        // Reached
        Ok(connection) => connection,
        // Not reached
        Err(error) => {
            // Note why
            tracing::warn!("Could not reach Redis: {error}");
            // Refuse
            return error_response(StatusCode::SERVICE_UNAVAILABLE, errors::COUNTERS_UNAVAILABLE);
        }
    };
    // Check the token and cost limits
    if let Err(limit_error) = limits::check(&mut connection, &applying, Utc::now()).await {
        // Refuse, saying why
        return limit_error_response(limit_error);
    }
    // Take stream places, if the answer is streamed
    let stream_keys = if streamed {
        // Take a place under each limit on streams
        match limits::start_stream(&mut connection, &applying).await {
            // Taken
            Ok(stream_keys) => stream_keys,
            // Too many streams, or Redis failed
            Err(limit_error) => return limit_error_response(limit_error),
        }
    } else {
        // A whole answer takes no stream place
        Vec::new()
    };
    // What to do when the answer is over
    let settlement = Settlement {
        // Gatey's Redis
        redis_client: state.redis_client.clone(),
        // The limits that applied
        limits: applying,
        // The places taken
        stream_keys,
        // Who called
        consumer_id: access.consumer_id.clone(),
        // Which bank
        bank_id: access.bank_id.clone(),
        // Which model
        model,
    };

    // Build the call to Anthropic's Messages API with Gatey's key
    let anthropic_request = anthropic_post(state, headers, "/v1/messages", anthropic_api_key, body);
    // Make the call
    let anthropic_response = match anthropic_request.send().await {
        // Anthropic answered (perhaps with an error, which is passed on)
        Ok(anthropic_response) => anthropic_response,
        // Anthropic could not be reached
        Err(error) => {
            // Note why
            tracing::warn!("Could not reach the Anthropic API: {error}");
            // Give back the stream places; no tokens were used
            settlement.settle(Usage::default()).await;
            // Say so
            return error_response(StatusCode::BAD_GATEWAY, errors::MODELS_UNAVAILABLE);
        }
    };
    // Anthropic's status, as an axum status
    let status = StatusCode::from_u16(anthropic_response.status().as_u16()).unwrap_or(StatusCode::BAD_GATEWAY);
    // Anthropic's content type, to pass on
    let content_type = anthropic_response.headers().get(header::CONTENT_TYPE).cloned();
    // Anthropic's request id, which helps when asking Anthropic about a call
    let request_id = anthropic_response.headers().get("request-id").cloned();

    // A streamed answer that started well: pass it on as it arrives, counting its tokens on the way
    let body = if streamed && status.is_success() {
        // Wrap Anthropic's stream
        Body::from_stream(CountedStream { inner: Box::pin(anthropic_response.bytes_stream()), reader: StreamUsageReader::default(), settlement: Some(settlement) })
    } else {
        // A whole answer: read it all
        let answer = match anthropic_response.bytes().await {
            // Read
            Ok(answer) => answer,
            // The connection broke while reading
            Err(error) => {
                // Note why
                tracing::warn!("The Anthropic API's answer broke off: {error}");
                // Nothing usable was delivered; give back the stream places
                settlement.settle(Usage::default()).await;
                // Say so
                return error_response(StatusCode::BAD_GATEWAY, errors::MODELS_UNAVAILABLE);
            }
        };
        // The tokens it reports; an error answer reports none
        let mut usage = Usage::default();
        // Read the usage, if the answer has one
        if let Some(reported) = serde_json::from_slice::<Value>(&answer).ok().as_ref().and_then(|answer_json| answer_json.get("usage")) {
            // Note it
            usage.update_from(reported);
        }
        // Count the tokens and give back any stream places
        settlement.settle(usage).await;
        // An error about Gatey's own account becomes Gatey's own error
        if let Some(own_error) = own_model_error(status, &answer) {
            // Instead of Anthropic's answer
            return own_error;
        }
        // Pass the answer on unchanged
        Body::from(answer)
    };
    // Build the answer with Anthropic's status, content type and request id
    let mut response = passed_on_response(status, body, content_type, request_id);
    // Tell proxies not to hold back a stream
    response.headers_mut().insert("x-accel-buffering", HeaderValue::from_static("no"));
    // Done
    response
}

// Put Gatey's id for the caller in metadata.user_id, replacing the caller's own
fn set_anthropic_user_id(request: &mut Value, user_id: Option<&str>) {
    // Only an object has metadata; a model call is always one
    let Some(request) = request.as_object_mut() else { return };
    // The caller's metadata, made an object if it was missing or something else
    let metadata = request.entry("metadata").or_insert_with(|| Value::Object(serde_json::Map::new()));
    // Anything that is not an object cannot hold the id
    if !metadata.is_object() {
        // Start again with an empty object
        *metadata = Value::Object(serde_json::Map::new());
    }
    // The object itself
    let Some(metadata) = metadata.as_object_mut() else { return };
    // Gatey's id, or none at all: the caller's own never goes on
    match user_id {
        // Replace whatever was there
        Some(user_id) => metadata.insert("user_id".to_string(), Value::String(user_id.to_string())),
        // Take the caller's out
        None => metadata.remove("user_id"),
    };
}

// A call to Anthropic at a path such as /v1/messages, with Gatey's key; the caller's Authorization header is never passed on
fn anthropic_post(state: &AppState, headers: &HeaderMap, path: &str, anthropic_api_key: &str, body: Bytes) -> reqwest::RequestBuilder {
    // The caller's API version, if sent; otherwise Gatey's
    let anthropic_version = headers.get("anthropic-version").and_then(|value| value.to_str().ok()).unwrap_or(&state.settings.anthropic_version).to_string();
    // The call, with Gatey's key
    let anthropic_request = state.model_client.post(format!("{}{path}", state.settings.anthropic_url))
        // Gatey's key
        .header("x-api-key", anthropic_api_key)
        // The API version
        .header("anthropic-version", anthropic_version)
        // The body is JSON
        .header(header::CONTENT_TYPE, "application/json")
        // The body as Gatey passes it on
        .body(body);
    // Pass on the caller's beta features, if any
    match headers.get("anthropic-beta") {
        // As sent
        Some(betas) => anthropic_request.header("anthropic-beta", betas.clone()),
        // None sent
        None => anthropic_request,
    }
}

// An answer passed on from Anthropic: its status and body, with its content type and request id when it gave them
fn passed_on_response(status: StatusCode, body: Body, content_type: Option<HeaderValue>, request_id: Option<HeaderValue>) -> Response {
    // The status and body
    let mut response = (status, body).into_response();
    // With Anthropic's content type
    if let Some(content_type) = content_type {
        // As Anthropic sent it
        response.headers_mut().insert(header::CONTENT_TYPE, content_type);
    }
    // With Anthropic's request id, which helps when asking Anthropic about a call
    if let Some(request_id) = request_id {
        // As Anthropic sent it
        response.headers_mut().insert("request-id", request_id);
    }
    // Done
    response
}

// POST /gatey/v1/messages/count_tokens: count the input tokens of a request that names no bank, checked at SYS
pub async fn post_count_tokens(State(state): State<Arc<AppState>>, headers: HeaderMap, body: Body) -> Response {
    // The same as at a bank, for SYS
    count_tokens_at_bank(&state, &headers, caller::SYSTEM_BANK_ID, body).await
}

// POST /gatey/v1/banks/{bank_id}/messages/count_tokens: count the input tokens of a request about one bank
pub async fn post_count_tokens_at_bank(State(state): State<Arc<AppState>>, Path(bank_id): Path<String>, headers: HeaderMap, body: Body) -> Response {
    // Check and count for this bank
    count_tokens_at_bank(&state, &headers, &bank_id, body).await
}

// Check the caller, then pass the request to Anthropic's token counting; no model is called, so no limit is checked or counted
async fn count_tokens_at_bank(state: &AppState, headers: &HeaderMap, bank_id: &str, body: Body) -> Response {
    // Who is calling and what they may do here; an answer is an error to give back as it is
    let access = match checked_access(state, headers, bank_id).await {
        // Known
        Ok(access) => access,
        // Not known: give back the error
        Err(error_answer) => return error_answer,
    };
    // The Role CanUseGatey is needed here, as for a model call
    if !access.can_use_gatey {
        // Refuse
        return error_response(StatusCode::FORBIDDEN, errors::CANNOT_USE_GATEY);
    }
    // Gatey's Anthropic key, or no token counts either
    let Some(anthropic_api_key) = state.settings.anthropic_api_key.as_deref() else {
        // Say the operator has not set it up
        return error_response(StatusCode::SERVICE_UNAVAILABLE, errors::MODELS_NOT_SET_UP);
    };
    // Read the body only now the caller is known, within the size and time limits
    let body = match guard::read_body(headers, body, crate::MAX_MODEL_REQUEST_BYTES, guard::BODY_READ_TIME_LIMIT).await {
        // Read
        Ok(body) => body,
        // Too large, too slow or broken
        Err(error_answer) => return error_answer,
    };
    // The request must be JSON naming a model, as for a model call
    let names_a_model = serde_json::from_slice::<Value>(&body).ok().is_some_and(|request| request.get("model").and_then(Value::as_str).is_some());
    // Otherwise it is refused here, not by Anthropic
    if !names_a_model {
        // Say the body is wrong
        return error_response(StatusCode::BAD_REQUEST, errors::INVALID_REQUEST_BODY);
    }
    // Make the call to Anthropic's token counting with Gatey's key
    let anthropic_response = match anthropic_post(state, headers, "/v1/messages/count_tokens", anthropic_api_key, body).send().await {
        // Anthropic answered (perhaps with an error, which is passed on)
        Ok(anthropic_response) => anthropic_response,
        // Anthropic could not be reached
        Err(error) => {
            // Note why
            tracing::warn!("Could not reach the Anthropic API to count tokens: {error}");
            // Say so
            return error_response(StatusCode::BAD_GATEWAY, errors::MODELS_UNAVAILABLE);
        }
    };
    // Anthropic's status, as an axum status
    let status = StatusCode::from_u16(anthropic_response.status().as_u16()).unwrap_or(StatusCode::BAD_GATEWAY);
    // Anthropic's content type, to pass on
    let content_type = anthropic_response.headers().get(header::CONTENT_TYPE).cloned();
    // Anthropic's request id, to pass on
    let request_id = anthropic_response.headers().get("request-id").cloned();
    // The whole answer, which is small
    let answer = match anthropic_response.bytes().await {
        // Read
        Ok(answer) => answer,
        // The connection broke while reading
        Err(error) => {
            // Note why
            tracing::warn!("The Anthropic API's token count broke off: {error}");
            // Say so
            return error_response(StatusCode::BAD_GATEWAY, errors::MODELS_UNAVAILABLE);
        }
    };
    // An error about Gatey's own account becomes Gatey's own error
    if let Some(own_error) = own_model_error(status, &answer) {
        // Instead of Anthropic's answer
        return own_error;
    }
    // Pass the answer on unchanged
    passed_on_response(status, Body::from(answer), content_type, request_id)
}

// Gatey's own error for an Anthropic error about Gatey's account, not the caller's request; None otherwise
fn own_model_error(status: StatusCode, answer: &[u8]) -> Option<Response> {
    // A success is passed on
    if status.is_success() {
        // Nothing to replace
        return None;
    }
    // Anthropic's error, if the answer has one
    let error = serde_json::from_slice::<Value>(answer).ok().and_then(|answer_json| answer_json.get("error").cloned()).unwrap_or(Value::Null);
    // Its type, such as rate_limit_error
    let error_type = error.get("type").and_then(Value::as_str).unwrap_or("");
    // Its message, where a low credit balance is named
    let message = error.get("message").and_then(Value::as_str).unwrap_or("").to_lowercase();
    // Which of Gatey's errors it becomes
    let (gatey_status, gatey_message) = if status.is_server_error() {
        // Anthropic failed or is overloaded
        (StatusCode::BAD_GATEWAY, errors::MODEL_PROVIDER_FAILED)
    } else if status == StatusCode::TOO_MANY_REQUESTS || error_type == "rate_limit_error" {
        // The organisation's rate limits, not the caller's Gatey limits
        (StatusCode::TOO_MANY_REQUESTS, errors::MODEL_PROVIDER_BUSY)
    } else if matches!(status.as_u16(), 401 | 402 | 403) || matches!(error_type, "authentication_error" | "permission_error" | "billing_error") || message.contains("credit balance") {
        // Gatey's key, credit or billing
        (StatusCode::SERVICE_UNAVAILABLE, errors::MODEL_ACCOUNT_REFUSED)
    } else {
        // About the caller's request: passed on as it is
        return None;
    };
    // Anthropic's own words, for whoever runs Gatey
    tracing::warn!(anthropic_status = status.as_u16(), anthropic_answer = %String::from_utf8_lossy(answer), "The Anthropic API refused a call because of Gatey's own account or its own failure");
    // Gatey's error in their place
    Some(error_response(gatey_status, gatey_message))
}

// The answer for a limit that stops a request
fn limit_error_response(limit_error: limits::LimitError) -> Response {
    // Each kind of reason
    match limit_error {
        // A token limit is reached in a period
        limits::LimitError::Reached { gatey_limit_id, period } => {
            // 429, naming the limit and the period
            error_response(StatusCode::TOO_MANY_REQUESTS, &format!("{} Limit {gatey_limit_id}, per {period}.", errors::LIMIT_REACHED))
        }
        // Too many streams at once
        limits::LimitError::TooManyStreams { gatey_limit_id } => {
            // 429, naming the limit
            error_response(StatusCode::TOO_MANY_REQUESTS, &format!("{} Limit {gatey_limit_id}, streams at the same time.", errors::LIMIT_REACHED))
        }
        // A cost limit, which Gatey cannot keep yet
        limits::LimitError::CostNotCounted { gatey_limit_id } => {
            // 403, naming the limit
            error_response(StatusCode::FORBIDDEN, &format!("{} Limit {gatey_limit_id}.", errors::COST_NOT_COUNTED))
        }
        // Redis failed
        limits::LimitError::CountersUnavailable(reason) => {
            // Note why
            tracing::warn!("Redis failed while checking limits: {reason}");
            // 503
            error_response(StatusCode::SERVICE_UNAVAILABLE, errors::COUNTERS_UNAVAILABLE)
        }
    }
}

// Tests for reading tokens
#[cfg(test)]
mod tests {
    // Use the code above
    use super::*;

    // Tokens are read from a stream even when its events are split across pieces
    #[test]
    fn tokens_are_read_from_a_stream_split_anywhere() {
        // A short streamed answer, as Anthropic sends it
        let stream = concat!(
            "event: message_start\n",
            "data: {\"type\":\"message_start\",\"message\":{\"id\":\"msg_1\",\"usage\":{\"input_tokens\":25,\"cache_read_input_tokens\":100,\"output_tokens\":1}}}\n\n",
            "event: content_block_delta\n",
            "data: {\"type\":\"content_block_delta\",\"index\":0,\"delta\":{\"type\":\"text_delta\",\"text\":\"Hello\"}}\n\n",
            "event: message_delta\n",
            "data: {\"type\":\"message_delta\",\"delta\":{\"stop_reason\":\"end_turn\"},\"usage\":{\"output_tokens\":12}}\n\n",
            "event: message_stop\n",
            "data: {\"type\":\"message_stop\"}\n\n",
        );
        // Feed it in pieces of 7 bytes, so events are split in the middle
        let mut reader = StreamUsageReader::default();
        // Each piece
        for piece in stream.as_bytes().chunks(7) {
            // Feed it
            reader.feed(piece);
        }
        // 25 input, 100 from the cache and 12 output (the last total, not added to the first)
        assert_eq!(reader.usage().total(), 137);
    }

    // A whole answer's usage is read in the same way
    #[test]
    fn a_whole_answers_usage_is_read() {
        // The usage of a whole answer
        let usage_json: Value = serde_json::json!({ "input_tokens": 10, "cache_creation_input_tokens": 5, "output_tokens": 20 });
        // Read it
        let mut usage = Usage::default();
        // Take the fields
        usage.update_from(&usage_json);
        // 10 + 5 + 20
        assert_eq!(usage.total(), 35);
    }

    // A Gatey whose OBP-API lets anyone in and whose Anthropic answers by the model asked for
    async fn gatey_with_fake_anthropic() -> AppState {
        // Anthropic's answer for each model name the tests use
        let count_tokens = |body: Bytes| async move {
            // The model asked for
            let model = serde_json::from_slice::<Value>(&body).ok().and_then(|request| request.get("model").and_then(Value::as_str).map(str::to_string)).unwrap_or_default();
            // As Anthropic answers in each case
            let (status, answer) = match model.as_str() {
                // Gatey's credit has run out
                "credit" => (400, r#"{"type":"error","error":{"type":"invalid_request_error","message":"Your credit balance is too low to access the Anthropic API."}}"#),
                // The organisation's rate limit
                "rate" => (429, r#"{"type":"error","error":{"type":"rate_limit_error","message":"Number of request tokens has exceeded your per-minute rate limit"}}"#),
                // Anthropic is overloaded
                "down" => (529, r#"{"type":"error","error":{"type":"overloaded_error","message":"Overloaded"}}"#),
                // Something wrong with the caller's request
                _ => (400, r#"{"type":"error","error":{"type":"invalid_request_error","message":"messages: field required"}}"#),
            };
            // With the status
            (StatusCode::from_u16(status).unwrap_or(StatusCode::BAD_REQUEST), answer)
        };
        // One fake for OBP-API and Anthropic together
        let fake = axum::Router::new()
            // Get My Gatey Access: every caller may use Gatey
            .route(
                "/obp/v7.0.0/banks/:bank_id/my/gatey-access",
                axum::routing::get(|| async { r#"{"consumer_id":"c1","consumer_name":"Opey","user_id":"u1","application_only":false,"bank_id":"SYS","can_use_gatey":true,"cost_currency":"EUR","limits":[]}"# }),
            )
            // Anthropic's token counting
            .route("/v1/messages/count_tokens", axum::routing::post(count_tokens));
        // Listen on any free port
        let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.expect("a free port");
        // The fake's address
        let fake_host = format!("http://{}", listener.local_addr().expect("an address"));
        // Serve the fake in the background
        tokio::spawn(async move { axum::serve(listener, fake).await.expect("the fake serves") });
        // Gatey, using the fake for both
        AppState {
            // The settings the handler reads
            settings: crate::settings::Settings {
                port: 0,
                obp_api_host: fake_host.clone(),
                public_url: "https://gatey.example.com".to_string(),
                anthropic_api_key: Some("test-key".to_string()),
                anthropic_url: fake_host,
                anthropic_version: "2023-06-01".to_string(),
                redis_url: "redis://127.0.0.1:1".to_string(),
                monitoring_bind: None,
                mask_bind: None,
                mask_key: None,
            },
            // Plain clients
            http_client: reqwest::Client::new(),
            // For the fake Anthropic
            model_client: reqwest::Client::new(),
            // Not used by token counts
            redis_client: redis::Client::open("redis://127.0.0.1:1").expect("a Redis address"),
            // A fixed key for the caller's id Anthropic sees
            user_id_key: TEST_KEY.to_string(),
            // No answers kept yet
            access_cache: caller::AccessCache::default(),
        }
    }

    // A masking key for the tests, long enough to be accepted
    const TEST_KEY: &str = "0123456789abcdef0123456789abcdef";

    // Gatey's id for a consumer, as it goes into metadata.user_id
    fn id_for(consumer_id: &str) -> String {
        // Made with the test key
        crate::masking::anthropic_user_id(TEST_KEY, consumer_id).expect("an id")
    }

    // A caller's own metadata.user_id is replaced, and other metadata is kept
    #[test]
    fn a_callers_own_user_id_is_replaced() {
        // A request that names its own user and something else
        let mut request = serde_json::json!({ "model": "m", "metadata": { "user_id": "someone-else", "other": 1 } });
        // Gatey sets its own
        set_anthropic_user_id(&mut request, Some(&id_for("c1")));
        // Gatey's id, not the caller's
        assert_eq!(request["metadata"]["user_id"].as_str(), Some(id_for("c1").as_str()));
        // The rest of the metadata is left alone
        assert_eq!(request["metadata"]["other"], 1);
    }

    // A request with no metadata, or metadata that is not an object, gets Gatey's id
    #[test]
    fn missing_or_wrong_metadata_gets_the_callers_id() {
        // Each kind of request
        for mut request in [serde_json::json!({ "model": "m" }), serde_json::json!({ "model": "m", "metadata": "x" })] {
            // Gatey sets its own
            set_anthropic_user_id(&mut request, Some(&id_for("c1")));
            // It is there
            assert_eq!(request["metadata"]["user_id"].as_str(), Some(id_for("c1").as_str()));
        }
    }

    // Two consumers get different ids, and neither shows its consumer_id
    #[test]
    fn two_consumers_get_different_user_ids() {
        // Two consumers' ids
        let (first, second) = (id_for("consumer-one"), id_for("consumer-two"));
        // Different
        assert_ne!(first, second);
        // Neither contains the consumer_id
        assert!(!first.contains("consumer-one") && !second.contains("consumer-two"));
    }

    // The same consumer always gets the same id, and another key gives another
    #[test]
    fn the_same_consumer_always_gets_the_same_user_id() {
        // Twice for the same consumer
        assert_eq!(id_for("c1"), id_for("c1"));
        // Another key gives another id
        assert_ne!(id_for("c1"), crate::masking::anthropic_user_id("another-key-another-key-another-key", "c1").expect("an id"));
    }

    // Count tokens for a model name through Gatey, and give back the status and body
    async fn count_for(state: &AppState, model: &str) -> (StatusCode, Value) {
        // The caller's token
        let mut headers = HeaderMap::new();
        // Any token: the fake accepts it
        headers.insert(header::AUTHORIZATION, HeaderValue::from_static("Bearer good"));
        // The request
        let body = Body::from(serde_json::json!({ "model": model, "messages": [] }).to_string());
        // Gatey's answer
        let response = count_tokens_at_bank(state, &headers, caller::SYSTEM_BANK_ID, body).await;
        // Its status
        let status = response.status();
        // Its body
        let bytes = axum::body::to_bytes(response.into_body(), usize::MAX).await.expect("a body");
        // As JSON
        (status, serde_json::from_slice(&bytes).expect("JSON"))
    }

    // A credit balance error from Anthropic reaches the caller as a GATEY- error
    #[tokio::test]
    async fn a_credit_balance_error_becomes_a_gatey_error() {
        // Gatey and its fakes
        let state = gatey_with_fake_anthropic().await;
        // Anthropic says the credit is too low
        let (status, body) = count_for(&state, "credit").await;
        // Gatey's own error, with no word from Anthropic
        assert_eq!((status, body["message"].as_str()), (StatusCode::SERVICE_UNAVAILABLE, Some(errors::MODEL_ACCOUNT_REFUSED)));
    }

    // The organisation's rate limits and Anthropic's own failures become Gatey's errors
    #[tokio::test]
    async fn rate_limits_and_failures_at_anthropic_become_gatey_errors() {
        // Gatey and its fakes
        let state = gatey_with_fake_anthropic().await;
        // A rate limit
        let (status, body) = count_for(&state, "rate").await;
        // Gatey's own 429
        assert_eq!((status, body["message"].as_str()), (StatusCode::TOO_MANY_REQUESTS, Some(errors::MODEL_PROVIDER_BUSY)));
        // Overloaded
        let (status, body) = count_for(&state, "down").await;
        // Gatey's own 502
        assert_eq!((status, body["message"].as_str()), (StatusCode::BAD_GATEWAY, Some(errors::MODEL_PROVIDER_FAILED)));
    }

    // An error about the caller's request is passed on as Anthropic gave it
    #[tokio::test]
    async fn an_error_about_the_request_is_passed_on() {
        // Gatey and its fakes
        let state = gatey_with_fake_anthropic().await;
        // A request Anthropic finds wrong
        let (status, body) = count_for(&state, "wrong").await;
        // Anthropic's own 400 and error
        assert_eq!((status, body["error"]["type"].as_str()), (StatusCode::BAD_REQUEST, Some("invalid_request_error")));
    }

    // A request without a token is refused at once, without reading its body or calling OBP-API
    #[tokio::test]
    async fn a_request_without_a_token_is_refused_unread() {
        // Gatey and its fakes
        let mut state = gatey_with_fake_anthropic().await;
        // An OBP-API that is not there: calling it would give 502, not 401
        state.settings.obp_api_host = "http://127.0.0.1:1".to_string();
        // Each handler that reads a body
        for handler in ["messages", "count_tokens"] {
            // A body that never finishes: reading it would wait for ever
            let body = Body::from_stream(futures_util::stream::pending::<Result<Bytes, std::io::Error>>());
            // No Authorization header
            let headers = HeaderMap::new();
            // Gatey's answer, which must come without waiting for the body
            let answer = async {
                // By handler
                match handler {
                    // A model call
                    "messages" => messages_at_bank(&state, &headers, caller::SYSTEM_BANK_ID, body).await,
                    // A token count
                    _ => count_tokens_at_bank(&state, &headers, caller::SYSTEM_BANK_ID, body).await,
                }
            };
            // Within five seconds
            let response = tokio::time::timeout(std::time::Duration::from_secs(5), answer).await.expect("an answer without reading the body");
            // Its status
            let status = response.status();
            // Its body
            let bytes = axum::body::to_bytes(response.into_body(), usize::MAX).await.expect("a body");
            // As JSON
            let answer: Value = serde_json::from_slice(&bytes).expect("JSON");
            // 401, saying there is no token
            assert_eq!((status, answer["message"].as_str()), (StatusCode::UNAUTHORIZED, Some(errors::NO_TOKEN)), "{handler}");
        }
    }
}
