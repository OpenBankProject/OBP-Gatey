// Gatey's counters for the limits OBP-API gives it, kept in Redis so every copy of Gatey shares them.
// A token limit counts input and output tokens together, per minute, hour, day and calendar month (UTC).
// Each period is one Redis key per limit, such as gatey:limit:<gatey_limit_id>:day:20261212, which expires once the period is over.
// A request is refused when any limit that applies has already reached its value for a period. The tokens of a request are added when its answer is complete, so one request can take a counter past its value.
// A stream limit counts the answers being streamed at this moment. Its key goes up when a stream starts and down when it ends.

// The calendar parts of the current time
use chrono::{DateTime, Datelike, Utc};
// Redis commands, run on an async connection
use redis::AsyncCommands;

// The limits as OBP-API gives them
use crate::caller::Limit;

// The unit of a limit that counts tokens
pub const TOKENS: &str = "tokens";
// The unit of a limit that counts cost
pub const COST: &str = "cost";
// How long a stream counter is kept after it last went up, in seconds, so a copy of Gatey that stops mid-stream cannot hold a place for ever
const STREAM_COUNTER_SECONDS: i64 = 15 * 60;

// Why a request may not go ahead
#[derive(Debug, PartialEq)]
pub enum LimitError {
    // A token limit is already reached for this period; the limit's id and the period's name
    Reached { gatey_limit_id: String, period: &'static str },
    // Too many answers are being streamed already; the limit's id
    TooManyStreams { gatey_limit_id: String },
    // A cost limit applies, and Gatey does not count cost yet
    CostNotCounted { gatey_limit_id: String },
    // Redis could not be reached, so Gatey cannot tell whether a limit is reached
    CountersUnavailable(String),
}

// Turn any Redis failure into CountersUnavailable
impl From<redis::RedisError> for LimitError {
    // Keep Redis's message for the log
    fn from(error: redis::RedisError) -> Self {
        // Gatey cannot count, so it must not let the request through
        LimitError::CountersUnavailable(error.to_string())
    }
}

// Whether a limit applies to a model: a limit with no model group applies to every model, and a group covers every model whose id starts with it (claude-haiku covers claude-haiku-5-5)
pub fn applies_to_model(limit: &Limit, model: &str) -> bool {
    // No group, or the model is in the group
    limit.model_group.as_deref().is_none_or(|model_group| model.starts_with(model_group))
}

// One counting period: its name, the limit's value for it, its Redis key suffix and how long the key is kept
struct Period {
    // minute, hour, day or month
    name: &'static str,
    // The limit's value for this period; -1 means no limit
    value: i64,
    // Names this period, such as day:20261212
    key_suffix: String,
    // Seconds to keep the key: a little longer than the period
    keep_seconds: i64,
}

// The four periods of a limit at a moment in time
fn periods(limit: &Limit, at: DateTime<Utc>) -> [Period; 4] {
    // Seconds since 1970, to number minutes and hours
    let seconds = at.timestamp();
    // The four periods
    [
        // This minute
        Period { name: "minute", value: limit.per_minute, key_suffix: format!("minute:{}", seconds / 60), keep_seconds: 2 * 60 },
        // This hour
        Period { name: "hour", value: limit.per_hour, key_suffix: format!("hour:{}", seconds / 3600), keep_seconds: 2 * 3600 },
        // Today, in UTC
        Period { name: "day", value: limit.per_day, key_suffix: format!("day:{}", at.format("%Y%m%d")), keep_seconds: 2 * 86400 },
        // This calendar month, in UTC
        Period { name: "month", value: limit.per_month, key_suffix: format!("month:{:04}{:02}", at.year(), at.month()), keep_seconds: 32 * 86400 },
    ]
}

// The Redis key of one limit in one period
fn counter_key(gatey_limit_id: &str, period: &Period) -> String {
    // gatey:limit:<id>:<period>
    format!("gatey:limit:{gatey_limit_id}:{}", period.key_suffix)
}

// The Redis key that counts one limit's streams
fn stream_key(gatey_limit_id: &str) -> String {
    // gatey:streams:<id>
    format!("gatey:streams:{gatey_limit_id}")
}

// Check that no limit stops this request: a cost limit stops it (Gatey does not count cost yet), and so does a token limit already reached in any period
pub async fn check(connection: &mut redis::aio::MultiplexedConnection, limits: &[Limit], at: DateTime<Utc>) -> Result<(), LimitError> {
    // Look at each limit in turn
    for limit in limits {
        // Gatey cannot keep a cost limit, so it must not let the request through
        if limit.unit == COST {
            // Say which limit
            return Err(LimitError::CostNotCounted { gatey_limit_id: limit.gatey_limit_id.clone() });
        }
        // Look at each period of the limit
        for period in periods(limit, at) {
            // -1 means no limit for this period
            if period.value < 0 {
                // Nothing to check
                continue;
            }
            // The tokens counted so far in this period; none yet is 0
            let used: Option<i64> = connection.get(counter_key(&limit.gatey_limit_id, &period)).await?;
            // Reached when what is used is at or over the value
            if used.unwrap_or(0) >= period.value {
                // Say which limit and period
                return Err(LimitError::Reached { gatey_limit_id: limit.gatey_limit_id.clone(), period: period.name });
            }
        }
    }
    // Nothing stops the request
    Ok(())
}

// Add a request's tokens to every period of every limit that applied to it
pub async fn record(connection: &mut redis::aio::MultiplexedConnection, limits: &[Limit], tokens: i64, at: DateTime<Utc>) -> Result<(), LimitError> {
    // Nothing to add for an answer that used no tokens
    if tokens <= 0 {
        // Done
        return Ok(());
    }
    // One atomic batch of commands
    let mut pipeline = redis::pipe();
    // Each limit that counts tokens
    for limit in limits.iter().filter(|limit| limit.unit == TOKENS) {
        // Each period, whether or not it has a value, so a value set later starts from what was really used
        for period in periods(limit, at) {
            // The key for this limit and period
            let key = counter_key(&limit.gatey_limit_id, &period);
            // Add the tokens
            pipeline.incr(&key, tokens).ignore();
            // Keep the key a little longer than its period
            pipeline.expire(&key, period.keep_seconds).ignore();
        }
    }
    // Run the batch
    pipeline.query_async::<()>(connection).await?;
    // Done
    Ok(())
}

// Take a place for a stream under every limit that limits streams; on refusal, give back the places already taken
pub async fn start_stream(connection: &mut redis::aio::MultiplexedConnection, limits: &[Limit]) -> Result<Vec<String>, LimitError> {
    // The stream keys counted up so far
    let mut taken: Vec<String> = Vec::new();
    // Each limit that limits streams (-1 means it does not)
    for limit in limits.iter().filter(|limit| limit.max_concurrent_streams >= 0) {
        // This limit's stream key
        let key = stream_key(&limit.gatey_limit_id);
        // Count this stream; Redis answers the new count
        let streams: i64 = connection.incr(&key, 1).await?;
        // Keep the key for a while only, in case a copy of Gatey stops without counting down
        let _: () = connection.expire(&key, STREAM_COUNTER_SECONDS).await?;
        // Remember it, so it can be counted down
        taken.push(key);
        // More streams than the limit allows
        if streams > limit.max_concurrent_streams {
            // Give back every place taken so far
            end_stream(connection, &taken).await;
            // Say which limit
            return Err(LimitError::TooManyStreams { gatey_limit_id: limit.gatey_limit_id.clone() });
        }
    }
    // The places taken, to give back when the stream ends
    Ok(taken)
}

// Give back the places a stream took
pub async fn end_stream(connection: &mut redis::aio::MultiplexedConnection, stream_keys: &[String]) {
    // Each place taken
    for key in stream_keys {
        // Count down; a failure only leaves the place held until the key expires
        if let Err(error) = connection.decr::<_, _, i64>(key, 1).await {
            // Note it for whoever runs Gatey
            tracing::warn!("Could not count down a stream in Redis: {error}");
        }
    }
}

// Tests for the parts that do not need Redis
#[cfg(test)]
mod tests {
    // Use the functions above
    use super::*;
    // Build fixed times for the tests
    use chrono::TimeZone;

    // A token limit for the tests
    fn limit(model_group: Option<&str>) -> Limit {
        // Values that are easy to tell apart
        Limit { gatey_limit_id: "l1".to_string(), unit: TOKENS.to_string(), model_group: model_group.map(str::to_string), per_minute: 1, per_hour: 2, per_day: 3, per_month: 4, max_concurrent_streams: -1 }
    }

    // A model group covers the models whose ids start with it
    #[test]
    fn a_model_group_covers_models_that_start_with_it() {
        // No group: every model
        assert!(applies_to_model(&limit(None), "claude-opus-5-5"));
        // The Haiku group covers Haiku
        assert!(applies_to_model(&limit(Some("claude-haiku")), "claude-haiku-5-5"));
        // But not Opus
        assert!(!applies_to_model(&limit(Some("claude-haiku")), "claude-opus-5-5"));
    }

    // Each period has its own key, and the month is the calendar month in UTC
    #[test]
    fn periods_are_named_by_the_calendar() {
        // 12 December 2026, 10:30 UTC
        let at = Utc.with_ymd_and_hms(2026, 12, 12, 10, 30, 0).unwrap();
        // The day and month keys of the limit
        let keys: Vec<String> = periods(&limit(None), at).iter().map(|period| counter_key("l1", period)).collect();
        // Today
        assert_eq!(keys[2], "gatey:limit:l1:day:20261212");
        // This month
        assert_eq!(keys[3], "gatey:limit:l1:month:202612");
    }
}
