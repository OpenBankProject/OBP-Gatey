// Who is calling Gatey, what they may do and the limits that apply, all worked out from the caller's own OBP access token.
// Gatey has no keys of its own: it asks OBP-API "Get My Gatey Access" (GET /obp/v7.0.0/banks/BANK_ID/my/gatey-access) with the caller's token.
// One call answers everything: the Consumer, the User (if a person is behind the call), whether CanUseGatey is held, and the limits.
// The client id is never read, kept or logged here: only consumer_id and user_id.

// The answers kept, by key
use std::collections::HashMap;
// One request at a time changes the kept answers
use std::sync::Mutex;
// How long an answer is kept
use std::time::{Duration, Instant};

// Serialize lets us send the access back as JSON; Deserialize lets us read OBP-API's answer
use serde::{Deserialize, Serialize};
// SHA-256, so a kept answer is found by a hash of the token, never the token
use sha2::{Digest, Sha256};

// The bank id OBP uses for requests that name no bank (Roles held there cover only such requests)
pub const SYSTEM_BANK_ID: &str = "SYS";
// The code OBP-API's "Bank not found" error starts with
const BANK_NOT_FOUND_CODE: &str = "OBP-30001";
// How long OBP-API's answer about a caller is kept, so a token does not reach OBP-API on every request
const ACCESS_KEPT_FOR: Duration = Duration::from_secs(15);
// The most answers kept at once
const MAX_ACCESS_KEPT: usize = 10_000;

// What OBP-API says about the caller at one bank (or at SYS)
#[derive(Clone, Debug, Deserialize, Serialize)]
pub struct Access {
    // The OBP Consumer (app) making the call; always present
    pub consumer_id: String,
    // The Consumer's name, for messages and logs
    pub consumer_name: String,
    // The OBP User behind the call, or None when an app acts as itself (client credentials)
    pub user_id: Option<String>,
    // True when the app acts as itself, with no User behind the call
    pub application_only: bool,
    // The bank this answer is about, or SYS for requests that name no bank
    pub bank_id: String,
    // Whether the caller holds CanUseGatey here, by OBP's usual rule
    pub can_use_gatey: bool,
    // The currency cost limits are counted in here, such as EUR
    pub cost_currency: String,
    // The limits that apply now; every one of them must be kept
    pub limits: Vec<Limit>,
}

// One limit on how much the caller may use Gatey, as OBP-API holds it
#[derive(Clone, Debug, Deserialize, Serialize)]
pub struct Limit {
    // The limit's id in OBP-API
    pub gatey_limit_id: String,
    // "tokens" (input and output together) or "cost" (minor units of cost_currency, such as cents)
    pub unit: String,
    // The group of models it applies to, or None for every model
    pub model_group: Option<String>,
    // The most per minute; -1 means no limit
    pub per_minute: i64,
    // The most per hour; -1 means no limit
    pub per_hour: i64,
    // The most per day; -1 means no limit
    pub per_day: i64,
    // The most per month; -1 means no limit
    pub per_month: i64,
    // The most answers streamed at the same time; -1 means no limit
    pub max_concurrent_streams: i64,
}

// Why the access could not be worked out
#[derive(Clone, Debug)]
pub enum CallerError {
    // The request had no "Authorization: Bearer ..." header
    NoToken,
    // The bank id in the path is not one OBP could have
    InvalidBankId,
    // OBP-API has no bank with this id
    BankNotFound,
    // OBP-API did not accept the token, with the status it gave (usually 401)
    Rejected(u16),
    // OBP-API could not be reached or answered with something unexpected
    ObpApiUnavailable(String),
}

// Take the token out of an "Authorization: Bearer <token>" header value
pub fn bearer_token(authorization_header: Option<&str>) -> Result<String, CallerError> {
    // No header at all means no token
    let header_value = authorization_header.ok_or(CallerError::NoToken)?;
    // The header must start with "Bearer "; anything else is not a token Gatey can pass on
    let token = header_value.strip_prefix("Bearer ").ok_or(CallerError::NoToken)?;
    // An empty token is the same as none
    if token.trim().is_empty() {
        // Say there was no token
        return Err(CallerError::NoToken);
    }
    // Hand back the token without surrounding spaces
    Ok(token.trim().to_string())
}

// Whether a bank id is one OBP could have: letters, digits, dots, hyphens and underscores, at most 255 of them
pub fn is_valid_bank_id(bank_id: &str) -> bool {
    // "." and ".." would make OBP-API's path climb up a level, to another endpoint
    if bank_id == "." || bank_id == ".." {
        // Refused
        return false;
    }
    // Not empty, not too long, and only the allowed characters
    !bank_id.is_empty() && bank_id.len() <= 255 && bank_id.chars().all(|character| character.is_ascii_alphanumeric() || matches!(character, '.' | '-' | '_'))
}

// Ask OBP-API what the token's owner may do through Gatey at this bank (SYSTEM_BANK_ID for requests that name no bank)
pub async fn access(http_client: &reqwest::Client, obp_api_host: &str, token: &str, bank_id: &str) -> Result<Access, CallerError> {
    // Refuse a bank id that could change the path OBP-API is called at
    if !is_valid_bank_id(bank_id) {
        // Say the bank id is wrong
        return Err(CallerError::InvalidBankId);
    }
    // v7.0.0 "Get My Gatey Access": needs no Role, and works for a User's token and an app's own token alike
    let access_url = format!("{obp_api_host}/obp/v7.0.0/banks/{bank_id}/my/gatey-access");
    // Call it with the caller's own token
    let response = http_client.get(&access_url).bearer_auth(token).send().await
        // A network failure means OBP-API is unavailable, not that the caller is wrong
        .map_err(|error| CallerError::ObpApiUnavailable(error.to_string()))?;
    // Decide from the status what kind of answer this is
    match response.status().as_u16() {
        // A good answer: read it
        200 => response.json::<Access>().await
            // An answer Gatey cannot read is OBP-API's problem, not the caller's
            .map_err(|error| CallerError::ObpApiUnavailable(error.to_string())),
        // 404: OBP-API has no such bank, or (from an OBP-API older than Get My Gatey Access) no such endpoint
        404 => {
            // Read the error message, if there is one
            let body = response.text().await.unwrap_or_default();
            // OBP-API's Bank Not Found error starts with OBP-30001
            if body.contains(BANK_NOT_FOUND_CODE) {
                // The bank is unknown
                Err(CallerError::BankNotFound)
            } else {
                // The endpoint is unknown: this OBP-API is too old for Gatey
                Err(CallerError::ObpApiUnavailable("OBP-API has no Get My Gatey Access endpoint; Gatey needs a newer OBP-API".to_string()))
            }
        }
        // 400, 401 and 403 mean OBP-API did not accept the token
        status @ (400 | 401 | 403) => Err(CallerError::Rejected(status)),
        // Anything else is OBP-API failing
        status => Err(CallerError::ObpApiUnavailable(format!("OBP-API answered HTTP {status}"))),
    }
}

// OBP-API's recent answers about callers, refusals included, each kept for a short time
#[derive(Default)]
pub struct AccessCache {
    // When each answer came, and the answer, by a hash of the token and bank id
    answers: Mutex<HashMap<String, (Instant, Result<Access, CallerError>)>>,
}

// Finding and keeping answers
impl AccessCache {
    // The answer kept for this key, if it is recent enough
    fn recent(&self, key: &str) -> Option<Result<Access, CallerError>> {
        // A lock poisoned by a panic still holds good answers
        let answers = self.answers.lock().unwrap_or_else(|poisoned| poisoned.into_inner());
        // Only an answer younger than the time it is kept for
        answers.get(key).filter(|(answered_at, _)| answered_at.elapsed() < ACCESS_KEPT_FOR).map(|(_, answer)| answer.clone())
    }

    // Keep an answer, making room first when the cache is full
    fn keep(&self, key: String, answer: Result<Access, CallerError>) {
        // A lock poisoned by a panic still holds good answers
        let mut answers = self.answers.lock().unwrap_or_else(|poisoned| poisoned.into_inner());
        // Full: drop the old answers, and every answer if that is not enough
        if answers.len() >= MAX_ACCESS_KEPT {
            // Old answers first
            answers.retain(|_, (answered_at, _)| answered_at.elapsed() < ACCESS_KEPT_FOR);
            // Still full: start again, which only costs OBP-API calls
            if answers.len() >= MAX_ACCESS_KEPT {
                // Empty it
                answers.clear();
            }
        }
        // Keep it, with the time now
        answers.insert(key, (Instant::now(), answer));
    }
}

// The key for a token at a bank: a SHA-256 hash, so the token itself is never kept
fn cache_key(token: &str, bank_id: &str) -> String {
    // Hash the token, a separator no token or bank id has, and the bank id
    let mut hasher = Sha256::new();
    // The token
    hasher.update(token.as_bytes());
    // The separator
    hasher.update([0u8]);
    // The bank id
    hasher.update(bank_id.as_bytes());
    // As hex
    hex::encode(hasher.finalize())
}

// As access(), but a recent answer for the same token and bank is used instead of asking OBP-API again
pub async fn cached_access(cache: &AccessCache, http_client: &reqwest::Client, obp_api_host: &str, token: &str, bank_id: &str) -> Result<Access, CallerError> {
    // Where the answer is kept
    let key = cache_key(token, bank_id);
    // A recent answer, refusals included
    if let Some(answer) = cache.recent(&key) {
        // Used as it is
        return answer;
    }
    // Ask OBP-API
    let answer = access(http_client, obp_api_host, token, bank_id).await;
    // OBP-API failing says nothing about the caller, so it is not kept
    if !matches!(answer, Err(CallerError::ObpApiUnavailable(_))) {
        // Keep the rest
        cache.keep(key, answer.clone());
    }
    // The answer
    answer
}

// Tests for the parts that do not need OBP-API running
#[cfg(test)]
mod tests {
    // Use the functions above
    use super::*;

    // A normal Bearer header gives its token
    #[test]
    fn a_bearer_header_gives_its_token() {
        // Take the token out of a well-formed header
        let token = bearer_token(Some("Bearer abc.def")).ok();
        // It is the part after "Bearer "
        assert_eq!(token.as_deref(), Some("abc.def"));
    }

    // A missing, empty or non-Bearer header gives no token
    #[test]
    fn other_headers_give_no_token() {
        // No header at all
        assert!(matches!(bearer_token(None), Err(CallerError::NoToken)));
        // "Bearer" with nothing after it
        assert!(matches!(bearer_token(Some("Bearer   ")), Err(CallerError::NoToken)));
        // A different scheme, such as DirectLogin
        assert!(matches!(bearer_token(Some("DirectLogin token=abc")), Err(CallerError::NoToken)));
    }

    // Bank ids that could change OBP-API's path are refused
    #[test]
    fn only_plain_bank_ids_are_accepted() {
        // Ordinary OBP bank ids
        assert!(is_valid_bank_id("gh.29.uk"));
        // The system bank id
        assert!(is_valid_bank_id(SYSTEM_BANK_ID));
        // An empty one
        assert!(!is_valid_bank_id(""));
        // One that climbs out of the path
        assert!(!is_valid_bank_id("../consumers"));
        // One with a query string
        assert!(!is_valid_bank_id("bank?x=1"));
    }

    // "." and ".." are refused, as they would change OBP-API's path
    #[test]
    fn dot_and_dot_dot_are_not_bank_ids() {
        // The current level
        assert!(!is_valid_bank_id("."));
        // The level above
        assert!(!is_valid_bank_id(".."));
        // Dots inside an id are still fine
        assert!(is_valid_bank_id("..."));
    }

    // OBP-API's answer is read, and fields Gatey does not use are ignored
    #[test]
    fn obp_apis_answer_is_read() {
        // A shortened answer from Get My Gatey Access
        let answer = r#"{"consumer_id":"c1","consumer_name":"Opey","user_id":null,"application_only":true,"bank_id":"SYS","can_use_gatey":true,
            "held_by":{"entitlement":false,"scope":true},"scopes_required":false,"cost_currency":"EUR",
            "limits":[{"gatey_limit_id":"l1","consumer_id":"c1","unit":"tokens","model_group":null,"per_minute":100,"per_hour":-1,"per_day":-1,"per_month":-1,"max_concurrent_streams":2,"from_date":"2026-01-01T00:00:00Z"}]}"#;
        // Read it
        let access: Access = serde_json::from_str(answer).expect("readable");
        // The app acts as itself
        assert!(access.application_only && access.user_id.is_none());
        // Its one limit is there
        assert_eq!(access.limits[0].per_minute, 100);
    }

    // access() asks the right OBP-API path with the caller's token, and turns OBP-API's answers into the right results
    #[tokio::test]
    async fn access_turns_obp_api_answers_into_results() {
        // A fake OBP-API: SYS answers for the token "good", "no-such-bank" is not found, and anything else is refused
        let fake_obp_api = axum::Router::new().route(
            // The same path as Get My Gatey Access
            "/obp/v7.0.0/banks/:bank_id/my/gatey-access",
            // One handler for every bank
            axum::routing::get(|axum::extract::Path(bank_id): axum::extract::Path<String>, headers: axum::http::HeaderMap| async move {
                // The token the fake was sent
                let authorization = headers.get("authorization").and_then(|value| value.to_str().ok()).unwrap_or("").to_string();
                // A bank the fake does not know
                if bank_id == "no-such-bank" {
                    // Answer as OBP-API does for an unknown bank
                    return (axum::http::StatusCode::NOT_FOUND, r#"{"code":404,"message":"OBP-30001: Bank not found. Please specify a valid value for BANK_ID."}"#.to_string());
                }
                // Any token but "good"
                if authorization != "Bearer good" {
                    // Answer as OBP-API does for a token it does not accept
                    return (axum::http::StatusCode::UNAUTHORIZED, "{}".to_string());
                }
                // A good answer for the bank asked about
                (axum::http::StatusCode::OK, format!(r#"{{"consumer_id":"c1","consumer_name":"Opey","user_id":"u1","application_only":false,"bank_id":"{bank_id}","can_use_gatey":true,"cost_currency":"EUR","limits":[]}}"#))
            }),
        );
        // Listen on any free port
        let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.expect("a free port");
        // The fake's address
        let fake_host = format!("http://{}", listener.local_addr().expect("an address"));
        // Serve the fake in the background
        tokio::spawn(async move { axum::serve(listener, fake_obp_api).await.expect("the fake serves") });
        // One client for every call
        let http_client = reqwest::Client::new();

        // A good token at SYS gives the access, for SYS
        let at_system = access(&http_client, &fake_host, "good", SYSTEM_BANK_ID).await.expect("access at SYS");
        // The answer is about SYS
        assert_eq!(at_system.bank_id, SYSTEM_BANK_ID);
        // And the caller may use Gatey
        assert!(at_system.can_use_gatey);
        // A token OBP-API refuses is Rejected, with OBP-API's status
        assert!(matches!(access(&http_client, &fake_host, "bad", "gh.29.uk").await, Err(CallerError::Rejected(401))));
        // An unknown bank is BankNotFound
        assert!(matches!(access(&http_client, &fake_host, "good", "no-such-bank").await, Err(CallerError::BankNotFound)));
        // A bank id that would change the path never reaches OBP-API
        assert!(matches!(access(&http_client, &fake_host, "good", "../x").await, Err(CallerError::InvalidBankId)));
        // A 404 without OBP's Bank Not Found code means this OBP-API does not have the endpoint
        assert!(matches!(access(&http_client, &format!("{fake_host}/older"), "good", "gh.29.uk").await, Err(CallerError::ObpApiUnavailable(_))));
        // Nothing listening is ObpApiUnavailable
        assert!(matches!(access(&http_client, "http://127.0.0.1:1", "good", SYSTEM_BANK_ID).await, Err(CallerError::ObpApiUnavailable(_))));
    }

    // The same token twice within the time an answer is kept calls OBP-API once, for a good token and a refused one
    #[tokio::test]
    async fn the_same_token_twice_calls_obp_api_once() {
        // Counting the calls the fake is sent
        use std::sync::atomic::{AtomicUsize, Ordering};
        // The count, shared with the fake
        let calls = std::sync::Arc::new(AtomicUsize::new(0));
        // The fake's copy
        let counted = calls.clone();
        // A fake OBP-API that accepts only "good" and counts every call
        let fake_obp_api = axum::Router::new().route(
            // The same path as Get My Gatey Access
            "/obp/v7.0.0/banks/:bank_id/my/gatey-access",
            // One handler for every bank
            axum::routing::get(move |headers: axum::http::HeaderMap| async move {
                // One more call
                counted.fetch_add(1, Ordering::SeqCst);
                // Any token but "good" is refused
                if headers.get("authorization").and_then(|value| value.to_str().ok()) != Some("Bearer good") {
                    // As OBP-API refuses
                    return (axum::http::StatusCode::UNAUTHORIZED, "{}".to_string());
                }
                // A good answer
                (axum::http::StatusCode::OK, r#"{"consumer_id":"c1","consumer_name":"Opey","user_id":"u1","application_only":false,"bank_id":"SYS","can_use_gatey":true,"cost_currency":"EUR","limits":[]}"#.to_string())
            }),
        );
        // Listen on any free port
        let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.expect("a free port");
        // The fake's address
        let fake_host = format!("http://{}", listener.local_addr().expect("an address"));
        // Serve the fake in the background
        tokio::spawn(async move { axum::serve(listener, fake_obp_api).await.expect("the fake serves") });
        // One client and one cache
        let (http_client, cache) = (reqwest::Client::new(), AccessCache::default());
        // A good token twice
        for _ in 0..2 {
            // Known both times
            assert!(cached_access(&cache, &http_client, &fake_host, "good", SYSTEM_BANK_ID).await.is_ok());
        }
        // OBP-API was asked once
        assert_eq!(calls.load(Ordering::SeqCst), 1);
        // A refused token twice
        for _ in 0..2 {
            // Refused both times
            assert!(matches!(cached_access(&cache, &http_client, &fake_host, "bad", SYSTEM_BANK_ID).await, Err(CallerError::Rejected(401))));
        }
        // OBP-API was asked once more
        assert_eq!(calls.load(Ordering::SeqCst), 2);
        // The same token at another bank is another question
        assert!(cached_access(&cache, &http_client, &fake_host, "good", "gh.29.uk").await.is_ok());
        // Asked again
        assert_eq!(calls.load(Ordering::SeqCst), 3);
    }

    // The cache's key is a hash that does not contain the token
    #[test]
    fn the_cache_key_does_not_contain_the_token() {
        // The key for a token
        let key = cache_key("secret-token", SYSTEM_BANK_ID);
        // Not the token
        assert!(!key.contains("secret-token"));
        // A SHA-256 hash in hex, and another bank gives another key
        assert!(key.len() == 64 && key != cache_key("secret-token", "gh.29.uk"));
    }
}
