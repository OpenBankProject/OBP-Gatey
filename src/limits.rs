// Gatey's counters for the limits OBP-API gives it, kept in Redis so every copy of Gatey shares them.
// A token limit counts input and output tokens together, per minute, hour, day and calendar month (UTC).
// Each period is one Redis key per limit, such as gatey:limit:<gatey_limit_id>:day:20261212, which expires once the period is over.
// Before a request, one atomic Redis step reserves the most it can use (max_tokens and an estimate of the input) in every period, or refuses it when any period would go over; nothing is added on a refusal.
// After the answer, each counter is put right by the difference between the reservation and the tokens Anthropic reported. So calls at the same moment cannot together take a counter past its value.
// A stream limit counts the model calls (streamed or not) in progress at this moment. Its key goes up in the reservation and down when the call is settled.

// Built once, on first use
use std::sync::LazyLock;

// The calendar parts of the current time
use chrono::{DateTime, Datelike, Utc};

// The limits as OBP-API gives them
use crate::caller::Limit;

// The unit of a limit that counts tokens
pub const TOKENS: &str = "tokens";
// The unit of a limit that counts cost
pub const COST: &str = "cost";
// How long a stream counter is kept after it last went up, in seconds, so a copy of Gatey that stops mid-call cannot hold a place for ever
const STREAM_COUNTER_SECONDS: i64 = 15 * 60;

// Checks every counter, then adds to all or none, in one atomic Redis step.
// KEYS: token counters, then stream counters. ARGV: tokens, token counters,
// then each key's most (-1: none) and seconds to keep. 0, or the key refused.
static RESERVE: LazyLock<redis::Script> = LazyLock::new(|| {
    redis::Script::new(
        r"
local tokens = tonumber(ARGV[1])
local counters = tonumber(ARGV[2])
for i = 1, #KEYS do
  local adding = tokens
  if i > counters then adding = 1 end
  local most = tonumber(ARGV[1 + 2 * i])
  if most >= 0 and tonumber(redis.call('GET', KEYS[i]) or '0') + adding > most then
    return i
  end
end
for i = 1, #KEYS do
  local adding = tokens
  if i > counters then adding = 1 end
  redis.call('INCRBY', KEYS[i], adding)
  redis.call('EXPIRE', KEYS[i], tonumber(ARGV[2 + 2 * i]))
end
return 0
",
    )
});

// Puts token counters right and gives back places; expired keys stay gone.
// KEYS as above. ARGV: tokens to add (below 0 takes off), token counters.
static SETTLE: LazyLock<redis::Script> = LazyLock::new(|| {
    redis::Script::new(
        r"
local difference = tonumber(ARGV[1])
local counters = tonumber(ARGV[2])
for i = 1, #KEYS do
  local now = redis.call('GET', KEYS[i])
  if now then
    if i <= counters then
      if difference ~= 0 then redis.call('INCRBY', KEYS[i], difference) end
    elseif tonumber(now) > 0 then
      redis.call('DECR', KEYS[i])
    end
  end
end
return 0
",
    )
});

// Why a request may not go ahead
#[derive(Debug, PartialEq)]
pub enum LimitError {
    // A token limit would be gone past in a period; the limit's id and period
    Reached { gatey_limit_id: String, period: &'static str },
    // Too many model calls are in progress already; the limit's id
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

// What a model call holds under its limits until it is settled
#[derive(Debug, Default)]
pub struct Reservation {
    // The token counters, one per period of each token limit
    counter_keys: Vec<String>,
    // The stream counters, one per limit on calls at the same time
    stream_keys: Vec<String>,
    // The tokens added to each token counter
    tokens: i64,
}

// Reading a reservation
impl Reservation {
    // The tokens reserved
    pub fn tokens(&self) -> i64 {
        // As added to each counter
        self.tokens
    }
}

// The most a call can use: max_tokens, and a token per 3 bytes of the body
pub fn tokens_to_reserve(max_tokens: i64, body_bytes: usize) -> i64 {
    // The input estimate, as large as an i64 can hold
    let input = i64::try_from(body_bytes / 3).unwrap_or(i64::MAX);
    // A missing or negative max_tokens adds nothing
    max_tokens.max(0).saturating_add(input)
}

// Reserve a call's tokens in every period, and its place, in one atomic step;
// if any period or place would go over, refuse it and add nothing.
pub async fn reserve(connection: &mut redis::aio::MultiplexedConnection, limits: &[Limit], tokens: i64, at: DateTime<Utc>) -> Result<Reservation, LimitError> {
    // Gatey cannot keep a cost limit, so it must not let the request through
    if let Some(limit) = limits.iter().find(|limit| limit.unit == COST) {
        // Say which limit
        return Err(LimitError::CostNotCounted { gatey_limit_id: limit.gatey_limit_id.clone() });
    }
    // What is reserved, if Redis agrees
    let mut reservation = Reservation { tokens, ..Reservation::default() };
    // For each key, its most and how long to keep it, in the script's order
    let mut key_args: Vec<i64> = Vec::new();
    // For each key, why the call is refused if that key would go over
    let mut refusals: Vec<LimitError> = Vec::new();
    // Every period, limited or not, so a value set later starts from real use
    for limit in limits.iter().filter(|limit| limit.unit == TOKENS) {
        // Each period
        for period in periods(limit, at) {
            // Its key
            reservation.counter_keys.push(counter_key(&limit.gatey_limit_id, &period));
            // Its value (-1 means no limit) and how long to keep it
            key_args.extend([period.value, period.keep_seconds]);
            // Why, if this one would go over
            refusals.push(LimitError::Reached { gatey_limit_id: limit.gatey_limit_id.clone(), period: period.name });
        }
    }
    // Each limit on calls at the same time (-1 means it has none)
    for limit in limits.iter().filter(|limit| limit.max_concurrent_streams >= 0) {
        // Its key
        reservation.stream_keys.push(stream_key(&limit.gatey_limit_id));
        // Its most, and how long to keep it if a copy of Gatey stops mid-call
        key_args.extend([limit.max_concurrent_streams, STREAM_COUNTER_SECONDS]);
        // Why, if this one would go over
        refusals.push(LimitError::TooManyStreams { gatey_limit_id: limit.gatey_limit_id.clone() });
    }
    // No counter applies, so there is nothing to ask Redis
    if refusals.is_empty() {
        // Nothing reserved
        return Ok(reservation);
    }
    // The script call: keys first, then the arguments
    let mut invocation = RESERVE.prepare_invoke();
    // Every key, token counters first
    for key in reservation.counter_keys.iter().chain(&reservation.stream_keys) {
        // In order
        invocation.key(key);
    }
    // The tokens and the number of token counters
    invocation.arg(tokens).arg(reservation.counter_keys.len());
    // Each key's pair
    for value in key_args {
        // In order
        invocation.arg(value);
    }
    // 0 when reserved, otherwise the number of the key that would go over
    let refused_at: usize = invocation.invoke_async(connection).await?;
    // Reserved
    if refused_at == 0 {
        // To settle when the call is over
        return Ok(reservation);
    }
    // Say which limit and period refused it
    Err(refusals.into_iter().nth(refused_at - 1).unwrap_or_else(|| LimitError::CountersUnavailable(format!("Redis named key {refused_at}, which Gatey did not send."))))
}

// Add (used - reserved) to each counter, and give back the places
pub async fn settle(connection: &mut redis::aio::MultiplexedConnection, reservation: &Reservation, tokens_used: i64) -> Result<(), LimitError> {
    // Nothing was reserved, so nothing to put right
    if reservation.counter_keys.is_empty() && reservation.stream_keys.is_empty() {
        // Done
        return Ok(());
    }
    // The script call
    let mut invocation = SETTLE.prepare_invoke();
    // Every key, token counters first
    for key in reservation.counter_keys.iter().chain(&reservation.stream_keys) {
        // In order
        invocation.key(key);
    }
    // Below 0 when the call used less than was reserved
    invocation.arg(tokens_used.max(0).saturating_sub(reservation.tokens)).arg(reservation.counter_keys.len());
    // Run it
    invocation.invoke_async::<i64>(connection).await?;
    // Done
    Ok(())
}

// The tests' Redis (GATEY_TEST_REDIS_URL or the local one), or None if absent
#[cfg(test)]
pub(crate) async fn test_redis() -> Option<(redis::Client, redis::aio::MultiplexedConnection)> {
    // Where it is
    let url = std::env::var("GATEY_TEST_REDIS_URL").unwrap_or_else(|_| "redis://127.0.0.1:6379".to_string());
    // A client for it
    let client = redis::Client::open(url).ok()?;
    // A connection, if it answers within a second
    let connection = tokio::time::timeout(std::time::Duration::from_secs(1), client.get_multiplexed_tokio_connection()).await.ok()?.ok()?;
    // Both, so a test can give Gatey the client
    Some((client, connection))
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

    // The reservation is max_tokens and a token for every 3 bytes of the body
    #[test]
    fn a_reservation_is_max_tokens_and_the_input_estimate() {
        // 64000 and 300 bytes
        assert_eq!(tokens_to_reserve(64000, 300), 64100);
        // A negative max_tokens counts as none
        assert_eq!(tokens_to_reserve(-5, 30), 10);
    }

    // 100000 tokens a day and 2 calls at once, with an id of its own
    fn daily_limit() -> Limit {
        // Only the day and streams are limited
        Limit { gatey_limit_id: uuid::Uuid::new_v4().to_string(), unit: TOKENS.to_string(), model_group: None, per_minute: -1, per_hour: -1, per_day: 100_000, per_month: -1, max_concurrent_streams: 2 }
    }

    // The tokens counted today under a limit
    async fn used_today(connection: &mut redis::aio::MultiplexedConnection, limit: &Limit) -> i64 {
        // Read the day's counter; none is 0
        let used: Option<i64> = redis::AsyncCommands::get(connection, counter_key(&limit.gatey_limit_id, &periods(limit, Utc::now())[2])).await.expect("the counter");
        // As a number
        used.unwrap_or(0)
    }

    // Calls at once cannot together go past a limit; a refusal adds nothing
    #[tokio::test]
    async fn parallel_reservations_cannot_together_go_past_a_limit() {
        // Skip without Redis
        let Some((client, mut connection)) = test_redis().await else {
            // Say so
            eprintln!("No Redis to test with: skipped.");
            // Nothing to test
            return;
        };
        // No limit on calls at once here, only the day's tokens
        let limit = Limit { max_concurrent_streams: -1, ..daily_limit() };
        // 50 calls of 9000 tokens at the same moment, each with its own connection
        let calls = (0..50).map(|_| {
            // This call's copy of the limit and client
            let (limit, client) = (limit.clone(), client.clone());
            // Reserve in the background
            tokio::spawn(async move {
                // Its own connection
                let mut connection = client.get_multiplexed_tokio_connection().await.expect("a connection");
                // Reserved or refused
                reserve(&mut connection, &[limit], 9000, Utc::now()).await
            })
        });
        // Wait for them all
        let results = futures_util::future::join_all(calls).await;
        // How many went ahead
        let reserved = results.iter().filter(|result| matches!(result, Ok(Ok(_)))).count();
        // 11 calls of 9000 fit in 100000; the 12th would make 108000
        assert_eq!(reserved, 11);
        // Only what went ahead was added
        assert_eq!(used_today(&mut connection, &limit).await, 99_000);
    }

    // Settling puts each counter right and gives back the place
    #[tokio::test]
    async fn settling_counts_what_was_used_and_gives_back_the_place() {
        // Skip without Redis
        let Some((_, mut connection)) = test_redis().await else {
            // Say so
            eprintln!("No Redis to test with: skipped.");
            // Nothing to test
            return;
        };
        // A limit of 2 calls at once
        let limit = daily_limit();
        // Two calls take both places
        let first = reserve(&mut connection, std::slice::from_ref(&limit), 5000, Utc::now()).await.expect("the first call");
        // The second
        let second = reserve(&mut connection, std::slice::from_ref(&limit), 5000, Utc::now()).await.expect("the second call");
        // A third is refused, and adds nothing
        let third = reserve(&mut connection, std::slice::from_ref(&limit), 5000, Utc::now()).await;
        // Refused for the places
        assert_eq!(third.err(), Some(LimitError::TooManyStreams { gatey_limit_id: limit.gatey_limit_id.clone() }));
        // Both reservations are counted
        assert_eq!(used_today(&mut connection, &limit).await, 10_000);
        // The first used 1200 tokens
        settle(&mut connection, &first, 1200).await.expect("settled");
        // The second used 7000, more than reserved
        settle(&mut connection, &second, 7000).await.expect("settled");
        // What they used
        assert_eq!(used_today(&mut connection, &limit).await, 8200);
        // Both places are back
        let streams: Option<i64> = redis::AsyncCommands::get(&mut connection, stream_key(&limit.gatey_limit_id)).await.expect("the stream counter");
        // None left
        assert_eq!(streams, Some(0));
    }
}
