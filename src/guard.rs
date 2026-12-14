// Gatey's guards against load from callers who have no valid token (DevOps security review of 14 Dec 2026, finding M3).
// A model call's body is read only after OBP-API has said who the caller is, and then with a size and a time limit.
// The server answers a fixed number of requests at once, refuses any more straight away, and gives each request a time limit.

// The count of free places is shared by every request
use std::sync::Arc;
// The time limits
use std::time::Duration;

// axum: the request, its body and headers, and the answer
use axum::{
    // The request body as it arrives
    body::Body,
    // The whole request, and the state a guard is given
    extract::{Request, State},
    // Headers and status codes
    http::{header, HeaderMap, StatusCode},
    // The rest of the server, called by a guard
    middleware::Next,
    // The answer
    response::Response,
};
// The body, once read
use bytes::Bytes;
// Taking the body's pieces one at a time
use futures_util::StreamExt;
// The places for requests answered at once
use tokio::sync::Semaphore;

// Gatey's errors, and its error answer
use crate::{error_response, errors};

// The longest a request body may take to arrive
pub const BODY_READ_TIME_LIMIT: Duration = Duration::from_secs(30);
// The longest any request but a model call may take
pub const REQUEST_TIME_LIMIT: Duration = Duration::from_secs(30);
// The longest a model call may take to start its answer; a whole answer can take minutes
pub const MODEL_CALL_TIME_LIMIT: Duration = Duration::from_secs(15 * 60);
// The longest a model call may take in all, its answer or stream included
pub const MODEL_CALL_TOTAL_TIME_LIMIT: Duration = Duration::from_secs(60 * 60);
// The most requests Gatey answers at once
pub const MAX_REQUESTS_AT_ONCE: usize = 1024;

// Read a whole request body, at most max_bytes of it, within time_limit; an Err is the answer to give back
pub async fn read_body(headers: &HeaderMap, body: Body, max_bytes: usize, time_limit: Duration) -> Result<Bytes, Response> {
    // The length the caller declared, if any
    let declared_length = headers.get(header::CONTENT_LENGTH).and_then(|value| value.to_str().ok()).and_then(|value| value.trim().parse::<u64>().ok());
    // A body declared too large is refused without reading any of it
    if declared_length.is_some_and(|length| length > max_bytes as u64) {
        // Say it is too large
        return Err(error_response(StatusCode::PAYLOAD_TOO_LARGE, errors::REQUEST_TOO_LARGE));
    }
    // Read the body piece by piece, stopping as soon as it is too large
    let reading = async move {
        // The pieces as they arrive
        let mut pieces = body.into_data_stream();
        // What has arrived so far
        let mut read = Vec::new();
        // Each piece
        while let Some(piece) = pieces.next().await {
            // A broken body is not a Messages request
            let piece = piece.map_err(|_| error_response(StatusCode::BAD_REQUEST, errors::INVALID_REQUEST_BODY))?;
            // Too large, whatever length was declared
            if read.len() + piece.len() > max_bytes {
                // Say so
                return Err(error_response(StatusCode::PAYLOAD_TOO_LARGE, errors::REQUEST_TOO_LARGE));
            }
            // Keep it
            read.extend_from_slice(&piece);
        }
        // The whole body
        Ok(Bytes::from(read))
    };
    // A body that does not arrive in time is cut off, so a slow caller cannot hold Gatey
    match tokio::time::timeout(time_limit, reading).await {
        // Read, or refused while reading
        Ok(result) => result,
        // Not in time
        Err(_) => Err(error_response(StatusCode::REQUEST_TIMEOUT, errors::REQUEST_TOO_SLOW)),
    }
}

// A guard that answers 503 at once when every place is taken, rather than letting requests pile up
pub async fn shed_load(State(places): State<Arc<Semaphore>>, request: Request, next: Next) -> Response {
    // Take a place, or refuse; the place is given back when the answer is ready
    let Ok(_place) = places.try_acquire_owned() else {
        // Every place is taken
        return error_response(StatusCode::SERVICE_UNAVAILABLE, errors::GATEY_BUSY);
    };
    // Answer the request
    next.run(request).await
}

// A guard that gives up on a request that takes longer than the limit it is given
pub async fn time_limit(State(limit): State<Duration>, request: Request, next: Next) -> Response {
    // Answer the request within the limit
    match tokio::time::timeout(limit, next.run(request)).await {
        // In time
        Ok(response) => response,
        // Too slow: whatever it waited for is dropped
        Err(_) => error_response(StatusCode::GATEWAY_TIMEOUT, errors::TOOK_TOO_LONG),
    }
}

// Tests for the guards
#[cfg(test)]
mod tests {
    // Use the guards above
    use super::*;
    // Routes for a small server to guard
    use axum::{routing::get, Router};
    // Sending one request to a router
    use tower::ServiceExt;

    // A body that never finishes: reading it waits for ever
    fn endless_body() -> Body {
        // A stream that never gives a piece
        Body::from_stream(futures_util::stream::pending::<Result<Bytes, std::io::Error>>())
    }

    // A body that never finishes is cut off by the time limit
    #[tokio::test]
    async fn a_body_that_never_finishes_is_cut_off_by_the_timeout() {
        // Read it with a short limit
        let read = read_body(&HeaderMap::new(), endless_body(), 1024, Duration::from_millis(100)).await;
        // Refused with 408
        assert_eq!(read.err().map(|answer| answer.status()), Some(StatusCode::REQUEST_TIMEOUT));
    }

    // A body declared larger than the limit is refused without being read
    #[tokio::test]
    async fn a_body_declared_too_large_is_refused_unread() {
        // A declared length over the limit
        let mut headers = HeaderMap::new();
        // Twice the limit used here
        headers.insert(header::CONTENT_LENGTH, "2048".parse().expect("a header value"));
        // Reading the endless body would end in 408, not 413
        let read = read_body(&headers, endless_body(), 1024, Duration::from_secs(2)).await;
        // Refused with 413 at once
        assert_eq!(read.err().map(|answer| answer.status()), Some(StatusCode::PAYLOAD_TOO_LARGE));
    }

    // A body that is larger than the limit is refused, even with no declared length
    #[tokio::test]
    async fn a_body_too_large_is_refused_while_reading() {
        // Too large by one byte
        let read = read_body(&HeaderMap::new(), Body::from(vec![b'x'; 1025]), 1024, Duration::from_secs(2)).await;
        // Refused with 413
        assert_eq!(read.err().map(|answer| answer.status()), Some(StatusCode::PAYLOAD_TOO_LARGE));
        // A body at the limit is read whole
        let read = read_body(&HeaderMap::new(), Body::from(vec![b'x'; 1024]), 1024, Duration::from_secs(2)).await;
        // All of it
        assert_eq!(read.ok().map(|body| body.len()), Some(1024));
    }

    // A request beyond the limit on requests at once is refused at once, and served when a place is free
    #[tokio::test]
    async fn a_request_beyond_the_limit_is_refused_at_once() {
        // One place
        let places = Arc::new(Semaphore::new(1));
        // A server with that one place
        let app = Router::new().route("/", get(|| async { "ok" })).layer(axum::middleware::from_fn_with_state(places.clone(), shed_load));
        // Another request holds the place
        let held = places.clone().try_acquire_owned().expect("the one place");
        // The next request is refused
        let response = app.clone().oneshot(Request::get("/").body(Body::empty()).expect("a request")).await.expect("an answer");
        // With 503
        assert_eq!(response.status(), StatusCode::SERVICE_UNAVAILABLE);
        // The other request ends
        drop(held);
        // Now one is served
        let response = app.oneshot(Request::get("/").body(Body::empty()).expect("a request")).await.expect("an answer");
        // With 200
        assert_eq!(response.status(), StatusCode::OK);
    }

    // A request that takes longer than its limit is given up on
    #[tokio::test]
    async fn a_slow_request_is_cut_off_by_its_time_limit() {
        // A handler that takes a second
        let slow = || async {
            // Wait
            tokio::time::sleep(Duration::from_secs(1)).await;
            // Then answer
            "late"
        };
        // A server with a limit of 50 milliseconds
        let app = Router::new().route("/", get(slow)).layer(axum::middleware::from_fn_with_state(Duration::from_millis(50), time_limit));
        // Ask it
        let response = app.oneshot(Request::get("/").body(Body::empty()).expect("a request")).await.expect("an answer");
        // With 504
        assert_eq!(response.status(), StatusCode::GATEWAY_TIMEOUT);
    }
}
