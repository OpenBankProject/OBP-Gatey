// Copyright (C) 2026 TESOBE GmbH
// SPDX-License-Identifier: AGPL-3.0-or-later
// Licensed under the GNU Affero General Public License v3 or later: see the LICENSE and NOTICE files.

//! Masking: replacing identifiers in text with hashes before the text goes to a model, and putting the real values back afterwards.
//!
//! `POST /local/mask` takes any JSON and answers the same JSON with identifiers in every string replaced by a hash such as `iban_hash_3f9a1c2e07`. `POST /local/unmask` does the opposite for hashes this Gatey made. Each hash is a keyed HMAC-SHA256 of the value, so the same value always gets the same hash while the key (`GATEY_MASK_KEY`) stays the same, and nobody without the key can work out the value from the hash.
//!
//! The quickest way to run them is `gatey mask` (or `cargo run -- mask`): only these endpoints, on `127.0.0.1:8097`, with no OBP-API, Redis or other settings needed. The key is `GATEY_MASK_KEY` if set; otherwise Gatey makes a random key the first time and keeps it in `~/.config/gatey/mask-key`, readable only by you, so the hashes stay the same from one run to the next.
//!
//! There is no sign-in. The endpoints are meant for programs on the same machine, such as Claude Code hooks, so they have a listener of their own that binds only to a loopback address (`GATEY_MASK_BIND`, for example `127.0.0.1:8097`), never to Gatey's public port. The hash-to-value table is kept in memory only, so after a restart Gatey can no longer unmask hashes it made before. Values are never logged.

// The hash-to-value table.
use std::collections::HashMap;
// The address the masking listener binds to.
use std::net::SocketAddr;
// The masker is shared by every request, and its table sits behind a lock.
use std::sync::{Arc, Mutex};

// Errors with a sentence saying what was being done.
use anyhow::Context;
// Reading the shared masker and allowing large bodies.
use axum::extract::{DefaultBodyLimit, State};
// POST routes.
use axum::routing::post;
// JSON bodies and the router.
use axum::{Json, Router};
// Keyed hashing.
use hmac::{Hmac, Mac};
// Finding identifiers in text.
use regex::{Captures, Regex};
// Any JSON value.
use serde_json::Value;
// The hash function under the HMAC.
use sha2::Sha256;

// HMAC with SHA-256, the keyed hash behind every placeholder.
type HmacSha256 = Hmac<Sha256>;

// The largest body the masking endpoints take: a large log, sent whole.
const MAX_BODY_BYTES: usize = 64 * 1024 * 1024;
// How many hex characters of the hash a placeholder normally keeps (40 bits).
const SHORT_HASH_HEX: usize = 10;
// How many it keeps in the rare case that two values share the short form.
const LONG_HASH_HEX: usize = 16;
// The shortest key Gatey accepts, so the hashes cannot be guessed by trying keys.
pub const MIN_KEY_LENGTH: usize = 32;
// Where `gatey mask` listens when GATEY_MASK_BIND is not set.
pub const DEFAULT_BIND: &str = "127.0.0.1:8097";

// Where the kind of a found value comes from.
enum Kind {
    // Always the same kind, such as "iban".
    Fixed(&'static str),
    // From the name before the value, such as username: in "username: alice".
    FromKey,
}

// One kind of identifier to look for.
struct Pattern {
    // What finds it.
    regex: Regex,
    // Which part of the match is the value to replace (0 for the whole match).
    value_group: usize,
    // What kind of value it is, which starts the placeholder.
    kind: Kind,
    // Whether a found value is really one of these, for patterns that find too much.
    accept: fn(&str) -> bool,
}

// Accept every value a pattern finds.
fn accept_all(_value: &str) -> bool {
    // The pattern alone is enough.
    true
}

// Accept an IPv4 address unless it is this machine or "any address", which say nothing about anyone.
fn accept_host(value: &str) -> bool {
    // 127.x.x.x is loopback, 0.0.0.0 means every interface.
    !(value.starts_with("127.") || value == "0.0.0.0")
}

// Accept a long number only if it passes the Luhn check that card numbers pass.
fn accept_card(value: &str) -> bool {
    // The running total.
    let mut sum = 0;
    // Go through the digits from the right.
    for (position, character) in value.chars().rev().enumerate() {
        // The digit's value; the pattern found only digits.
        let mut digit = character.to_digit(10).unwrap_or(0);
        // Every second digit from the right is doubled.
        if position % 2 == 1 {
            // Double it.
            digit *= 2;
            // A two-digit result counts as the sum of its digits.
            if digit > 9 {
                // The same as adding its two digits.
                digit -= 9;
            }
        }
        // Add it to the total.
        sum += digit;
    }
    // A card number's total is a multiple of 10.
    sum % 10 == 0
}

// The kind of value that follows a name such as username or account_number.
fn kind_from_key(key: &str) -> &'static str {
    // Compare without caring about capitals.
    match key.to_ascii_lowercase().as_str() {
        // Names of a person or login.
        "username" | "user_name" | "sub" => "user",
        // A customer number.
        "customer_number" => "customer",
        // An account number.
        "account_number" => "account",
        // Everything else the pattern finds is a phone number.
        _ => "phone",
    }
}

// Replaces identifiers with hashes, and hashes it made with the values again.
pub struct Masker {
    // The HMAC key, from GATEY_MASK_KEY.
    key: Vec<u8>,
    // Every placeholder made so far, with its real value.
    table: Mutex<HashMap<String, String>>,
    // The identifiers to look for, in the order they are looked for.
    patterns: Vec<Pattern>,
    // What a placeholder looks like, for unmasking and for leaving placeholders alone.
    placeholder: Regex,
}

// What a masker does.
impl Masker {
    // A masker with this key and an empty table.
    pub fn new(key: &str) -> Masker {
        // The patterns, most specific first: later patterns never see what earlier ones replaced.
        let patterns = vec![
            // An email address.
            Pattern { regex: Regex::new(r"[A-Za-z0-9._%+-]+@[A-Za-z0-9-]+(?:\.[A-Za-z0-9-]+)*\.[A-Za-z]{2,}").unwrap(), value_group: 0, kind: Kind::Fixed("email"), accept: accept_all },
            // A value after a name such as username:, "sub": or account_number=.
            Pattern { regex: Regex::new(r#"(?i)\b(username|user_name|sub|customer_number|account_number|phone_number|phone|mobile)\b("?\s*[:=]\s*"?)([^\s"',;)}\]]+)"#).unwrap(), value_group: 3, kind: Kind::FromKey, accept: accept_all },
            // A username in a URL path, such as /username/alice.
            Pattern { regex: Regex::new(r#"/username/([^/\s?"'#]+)"#).unwrap(), value_group: 1, kind: Kind::Fixed("user"), accept: accept_all },
            // A UUID: user, consent, payment and correlation ids.
            Pattern { regex: Regex::new(r"\b[0-9a-fA-F]{8}-[0-9a-fA-F]{4}-[0-9a-fA-F]{4}-[0-9a-fA-F]{4}-[0-9a-fA-F]{12}\b").unwrap(), value_group: 0, kind: Kind::Fixed("id"), accept: accept_all },
            // An IBAN: two letters, two check digits, then 11 to 30 capitals or digits.
            Pattern { regex: Regex::new(r"\b[A-Z]{2}[0-9]{2}[A-Z0-9]{11,30}\b").unwrap(), value_group: 0, kind: Kind::Fixed("iban"), accept: accept_all },
            // An IPv4 address.
            Pattern { regex: Regex::new(r"\b(?:25[0-5]|2[0-4][0-9]|1?[0-9]?[0-9])(?:\.(?:25[0-5]|2[0-4][0-9]|1?[0-9]?[0-9])){3}\b").unwrap(), value_group: 0, kind: Kind::Fixed("host"), accept: accept_host },
            // A card number: 15 to 19 digits that pass the Luhn check (shorter runs are often timestamps).
            Pattern { regex: Regex::new(r"\b[0-9]{15,19}\b").unwrap(), value_group: 0, kind: Kind::Fixed("card"), accept: accept_card },
        ];
        // Build the masker.
        Masker {
            // The key as bytes.
            key: key.as_bytes().to_vec(),
            // Nothing masked yet.
            table: Mutex::new(HashMap::new()),
            // The patterns above.
            patterns,
            // A kind in small letters, _hash_, then 10 or 16 hex characters.
            placeholder: Regex::new(r"\b[a-z]+_hash_(?:[0-9a-f]{16}|[0-9a-f]{10})\b").unwrap(),
        }
    }

    // The placeholder for one value of one kind, remembered so it can be unmasked.
    fn placeholder_for(&self, kind: &str, value: &str) -> String {
        // HMAC accepts a key of any length, so this cannot fail.
        let mut mac = HmacSha256::new_from_slice(&self.key).expect("HMAC takes a key of any length");
        // The kind goes into the hash, so an IBAN and a username never share one.
        mac.update(kind.as_bytes());
        // A separator between kind and value.
        mac.update(b":");
        // The value itself.
        mac.update(value.as_bytes());
        // The hash in hex.
        let digest = hex::encode(mac.finalize().into_bytes());
        // The usual, short placeholder.
        let short_placeholder = format!("{kind}_hash_{}", &digest[..SHORT_HASH_HEX]);
        // Lock the table; a panic elsewhere while holding it leaves it still usable.
        let mut table = self.table.lock().unwrap_or_else(|poisoned| poisoned.into_inner());
        // Look for the short placeholder.
        match table.get(&short_placeholder) {
            // New: remember it.
            None => {
                // The real value for later unmasking.
                table.insert(short_placeholder.clone(), value.to_string());
                // Use it.
                short_placeholder
            }
            // Already made for this same value.
            Some(existing_value) if existing_value == value => short_placeholder,
            // Already made for another value: use a longer one, so each placeholder has one value.
            Some(_) => {
                // The long placeholder.
                let long_placeholder = format!("{kind}_hash_{}", &digest[..LONG_HASH_HEX]);
                // Remember it, if not already.
                table.entry(long_placeholder.clone()).or_insert_with(|| value.to_string());
                // Use it.
                long_placeholder
            }
        }
    }

    // Text with every identifier replaced, and how many were replaced.
    pub fn mask_text(&self, text: &str) -> (String, usize) {
        // The text as it changes, pattern by pattern.
        let mut masked_text = text.to_string();
        // How many values were replaced.
        let mut masked_count = 0;
        // One pattern at a time.
        for pattern in &self.patterns {
            // Replace each match.
            masked_text = pattern
                .regex
                .replace_all(&masked_text, |captures: &Captures| {
                    // The whole match.
                    let whole_match = captures.get(0).unwrap();
                    // The part that is the value; the patterns always have this group when they match.
                    let value_match = captures.get(pattern.value_group).unwrap();
                    // The value's text.
                    let value = value_match.as_str();
                    // Leave a value that is already a placeholder, or one the pattern does not really accept.
                    if self.placeholder.is_match(value) || !(pattern.accept)(value) {
                        // The match unchanged.
                        return whole_match.as_str().to_string();
                    }
                    // The kind of value.
                    let kind = match pattern.kind {
                        // Fixed by the pattern.
                        Kind::Fixed(kind) => kind,
                        // From the name before the value (group 1).
                        Kind::FromKey => kind_from_key(captures.get(1).map(|key| key.as_str()).unwrap_or("")),
                    };
                    // One more value masked.
                    masked_count += 1;
                    // What comes before the value inside the match.
                    let before = &whole_match.as_str()[..value_match.start() - whole_match.start()];
                    // What comes after it.
                    let after = &whole_match.as_str()[value_match.end() - whole_match.start()..];
                    // The match with only the value replaced.
                    format!("{before}{}{after}", self.placeholder_for(kind, value))
                })
                // As an owned string again.
                .into_owned();
        }
        // The masked text and the count.
        (masked_text, masked_count)
    }

    // Text with every placeholder this masker made replaced by its value, and how many were replaced.
    pub fn unmask_text(&self, text: &str) -> (String, usize) {
        // How many were replaced.
        let mut unmasked_count = 0;
        // Lock the table once for the whole text.
        let table = self.table.lock().unwrap_or_else(|poisoned| poisoned.into_inner());
        // Replace each placeholder found.
        let unmasked_text = self
            .placeholder
            .replace_all(text, |captures: &Captures| {
                // The placeholder found.
                let placeholder = captures.get(0).unwrap().as_str();
                // Its value, if this masker made it.
                match table.get(placeholder) {
                    // Known: put the value back.
                    Some(value) => {
                        // One more value unmasked.
                        unmasked_count += 1;
                        // The real value.
                        value.clone()
                    }
                    // Not made here: leave it as it is.
                    None => placeholder.to_string(),
                }
            })
            // As an owned string.
            .into_owned();
        // The unmasked text and the count.
        (unmasked_text, unmasked_count)
    }

    // A JSON value with every string in it masked; objects, arrays and other values keep their shape.
    pub fn mask_json(&self, value: Value) -> (Value, usize) {
        // Use the shared walk with mask_text.
        walk_strings(value, &|text| self.mask_text(text))
    }

    // A JSON value with every string in it unmasked.
    pub fn unmask_json(&self, value: Value) -> (Value, usize) {
        // Use the shared walk with unmask_text.
        walk_strings(value, &|text| self.unmask_text(text))
    }
}

// Apply a change to every string in a JSON value, keeping everything else, and add up the counts.
fn walk_strings(value: Value, change: &dyn Fn(&str) -> (String, usize)) -> (Value, usize) {
    // What kind of JSON value it is.
    match value {
        // A string: change it.
        Value::String(text) => {
            // The changed text and its count.
            let (changed_text, count) = change(&text);
            // Back as a JSON string.
            (Value::String(changed_text), count)
        }
        // An array: change each element.
        Value::Array(elements) => {
            // The total count.
            let mut total = 0;
            // Each element changed, in order.
            let changed_elements = elements
                .into_iter()
                .map(|element| {
                    // Change this element.
                    let (changed_element, count) = walk_strings(element, change);
                    // Add its count.
                    total += count;
                    // Keep it.
                    changed_element
                })
                // Collect them into a list.
                .collect();
            // Back as a JSON array.
            (Value::Array(changed_elements), total)
        }
        // An object: change each value; the names stay as they are.
        Value::Object(fields) => {
            // The total count.
            let mut total = 0;
            // Each field with its value changed.
            let changed_fields = fields
                .into_iter()
                .map(|(name, field_value)| {
                    // Change this field's value.
                    let (changed_value, count) = walk_strings(field_value, change);
                    // Add its count.
                    total += count;
                    // Keep the name with the new value.
                    (name, changed_value)
                })
                // Collect them into an object.
                .collect();
            // Back as a JSON object.
            (Value::Object(changed_fields), total)
        }
        // Numbers, true, false and null stay as they are.
        other => (other, 0),
    }
}

// POST /local/mask: the same JSON, with identifiers in every string replaced by hashes.
async fn post_mask(State(masker): State<Arc<Masker>>, Json(body): Json<Value>) -> Json<Value> {
    // Mask it.
    let (masked_body, masked_count) = masker.mask_json(body);
    // Log how many, never what.
    tracing::info!(masked_count, "masked a request");
    // Answer with the masked JSON.
    Json(masked_body)
}

// POST /local/unmask: the same JSON, with hashes this Gatey made replaced by their values.
async fn post_unmask(State(masker): State<Arc<Masker>>, Json(body): Json<Value>) -> Json<Value> {
    // Unmask it.
    let (unmasked_body, unmasked_count) = masker.unmask_json(body);
    // Log how many, never what.
    tracing::info!(unmasked_count, "unmasked a request");
    // Answer with the unmasked JSON.
    Json(unmasked_body)
}

// The masking routes, with their own masker.
pub fn router(masker: Arc<Masker>) -> Router {
    // Two POST routes.
    Router::new()
        // Mask.
        .route("/local/mask", post(post_mask))
        // Unmask.
        .route("/local/unmask", post(post_unmask))
        // Allow large bodies, such as a whole log.
        .layer(DefaultBodyLimit::max(MAX_BODY_BYTES))
        // Give both handlers the masker.
        .with_state(masker)
}

// Bind the masking listener, refusing any address but a loopback one: the endpoints have no sign-in.
pub async fn bind(address: &str) -> anyhow::Result<tokio::net::TcpListener> {
    // The address from GATEY_MASK_BIND, such as 127.0.0.1:8097.
    let socket_address: SocketAddr = address.parse().with_context(|| format!("invalid GATEY_MASK_BIND: {address}"))?;
    // Only this machine may use the endpoints.
    if !socket_address.ip().is_loopback() {
        // Say why, and what to give instead.
        anyhow::bail!("GATEY_MASK_BIND must be a loopback address such as 127.0.0.1:8097, not {socket_address}: the masking endpoints have no sign-in, so only programs on this machine may use them");
    }
    // The listener.
    tokio::net::TcpListener::bind(socket_address).await.with_context(|| format!("failed to bind GATEY_MASK_BIND {socket_address}"))
}

// The masking key: GATEY_MASK_KEY if given, otherwise the key file, made with a random key the first time.
pub fn key(key_from_environment: Option<&str>) -> anyhow::Result<String> {
    // A key given in the environment.
    if let Some(given_key) = key_from_environment {
        // Without spaces at either end.
        let given_key = given_key.trim();
        // Too short a key could be guessed.
        if given_key.len() < MIN_KEY_LENGTH {
            // Say what to give instead.
            anyhow::bail!("GATEY_MASK_KEY must be at least {MIN_KEY_LENGTH} characters, for example the output of: openssl rand -hex 32. Or leave it out, and Gatey keeps a key in ~/.config/gatey/mask-key");
        }
        // Use it.
        return Ok(given_key.to_string());
    }
    // The folder for Gatey's own files: $XDG_CONFIG_HOME/gatey, or ~/.config/gatey.
    let folder = match std::env::var("XDG_CONFIG_HOME").ok().filter(|path| !path.is_empty()) {
        // The XDG folder, if set.
        Some(config_home) => std::path::PathBuf::from(config_home).join("gatey"),
        // Otherwise under the home folder.
        None => std::path::PathBuf::from(std::env::var("HOME").context("HOME is not set, so Gatey cannot keep a masking key: set GATEY_MASK_KEY")?).join(".config").join("gatey"),
    };
    // The key file.
    let key_path = folder.join("mask-key");
    // Use the key kept from an earlier run, if there is one.
    if let Ok(kept_key) = std::fs::read_to_string(&key_path) {
        // Use it, without its newline.
        return Ok(kept_key.trim().to_string());
    }
    // Make the folder.
    std::fs::create_dir_all(&folder).with_context(|| format!("failed to make {}", folder.display()))?;
    // A random key: two random UUIDs, 64 hex characters.
    let new_key = format!("{}{}", uuid::Uuid::new_v4().simple(), uuid::Uuid::new_v4().simple());
    // Unix file options, to make it readable only by its owner.
    use std::os::unix::fs::OpenOptionsExt;
    // Make the file, only if it is not there yet, readable and writable only by you.
    let mut key_file = std::fs::OpenOptions::new().write(true).create_new(true).mode(0o600).open(&key_path).with_context(|| format!("failed to make {}", key_path.display()))?;
    // Writing to the file.
    use std::io::Write;
    // Write the key.
    writeln!(key_file, "{new_key}").with_context(|| format!("failed to write {}", key_path.display()))?;
    // Say where it is, never what it is.
    tracing::info!(key_file = %key_path.display(), "made a new masking key");
    // Use it.
    Ok(new_key)
}

// The opaque id Anthropic sees for a caller: a keyed hash of its consumer_id.
pub fn anthropic_user_id(key: &str, consumer_id: &str) -> Option<String> {
    // HMAC takes a key of any length, but the error is still handled.
    let mut mac = HmacSha256::new_from_slice(key.as_bytes()).ok()?;
    // A prefix of its own, so it never matches a masking hash.
    mac.update(b"anthropic-user:");
    // The Consumer, which Anthropic never sees.
    mac.update(consumer_id.as_bytes());
    // The hash in hex, with a prefix that says what it is.
    Some(format!("gatey_consumer_{}", hex::encode(mac.finalize().into_bytes())))
}

// Bind the masking listener and make its masker; the answer is the server, to be awaited.
pub async fn prepare(bind_address: &str, key_from_environment: Option<&str>) -> anyhow::Result<axum::serve::Serve<Router, Router>> {
    // The key first, so a bad key stops Gatey before it listens.
    let mask_key = key(key_from_environment)?;
    // Refused unless it is a loopback address.
    let listener = bind(bind_address).await?;
    // Where it listens, for the log.
    let address = listener.local_addr()?;
    // Said once at start-up, with how to try it.
    tracing::info!(%address, "masking endpoints listening (this machine only). Try: curl -s http://{address}/local/mask -H 'Content-Type: application/json' -d '\"server 10.99.1.5\"'");
    // The server, ready to run.
    Ok(axum::serve(listener, router(Arc::new(Masker::new(&mask_key)))))
}

#[cfg(test)]
mod tests {
    // The functions under test.
    use super::*;
    // Building JSON in the tests.
    use serde_json::json;

    // A key long enough for the tests.
    const TEST_KEY: &str = "test-key-that-is-at-least-32-characters-long";

    #[test]
    fn identifiers_in_a_log_line_are_masked_and_the_rest_is_kept() {
        // A masker.
        let masker = Masker::new(TEST_KEY);
        // A line like those in the ttk log.
        let line = "Could not find server '10.99.1.5' for username: alice.smith, consent 4c0001f3-dda1-43ba-bb69-ed6b34c9d341 on MK07290500002798282, mail bob@example.com";
        // Mask it.
        let (masked_line, masked_count) = masker.mask_text(line);
        // Five values masked.
        assert_eq!(masked_count, 5);
        // None of them are left.
        for value in ["10.99.1.5", "alice.smith", "4c0001f3-dda1-43ba-bb69-ed6b34c9d341", "MK07290500002798282", "bob@example.com"] {
            // Not in the masked line.
            assert!(!masked_line.contains(value), "{value} was not masked: {masked_line}");
        }
        // Each kind is named.
        for kind in ["host_hash_", "user_hash_", "id_hash_", "iban_hash_", "email_hash_"] {
            // In the masked line.
            assert!(masked_line.contains(kind), "{kind} missing: {masked_line}");
        }
        // The words around them are kept.
        assert!(masked_line.starts_with("Could not find server '"));
        // And the name before the username.
        assert!(masked_line.contains("username: user_hash_"));
    }

    #[test]
    fn unmasking_gives_back_the_original_text() {
        // A masker.
        let masker = Masker::new(TEST_KEY);
        // Some text.
        let line = "grep MK07290500002798282 and 10.99.1.5 in the log";
        // Masked.
        let (masked_line, _) = masker.mask_text(line);
        // Then unmasked.
        let (unmasked_line, unmasked_count) = masker.unmask_text(&masked_line);
        // The same as at the start.
        assert_eq!(unmasked_line, line);
        // Two values put back.
        assert_eq!(unmasked_count, 2);
    }

    #[test]
    fn the_same_value_gets_the_same_hash_and_a_different_key_a_different_one() {
        // Two maskers with the same key.
        let first = Masker::new(TEST_KEY);
        // The second.
        let second = Masker::new(TEST_KEY);
        // One with another key.
        let other = Masker::new("another-key-that-is-at-least-32-characters");
        // The same value through each.
        let (first_masked, _) = first.mask_text("10.99.1.5");
        // Through the second.
        let (second_masked, _) = second.mask_text("10.99.1.5");
        // Through the other.
        let (other_masked, _) = other.mask_text("10.99.1.5");
        // Same key, same hash.
        assert_eq!(first_masked, second_masked);
        // Other key, other hash.
        assert_ne!(first_masked, other_masked);
    }

    #[test]
    fn masking_masked_text_again_changes_nothing() {
        // A masker.
        let masker = Masker::new(TEST_KEY);
        // Masked once.
        let (once, _) = masker.mask_text("username: alice and sub: bob");
        // Masked again.
        let (twice, count) = masker.mask_text(&once);
        // No change.
        assert_eq!(once, twice);
        // Nothing new masked.
        assert_eq!(count, 0);
    }

    #[test]
    fn a_hash_this_masker_did_not_make_is_left_alone() {
        // A masker with an empty table.
        let masker = Masker::new(TEST_KEY);
        // A placeholder from somewhere else.
        let (text, count) = masker.unmask_text("look at iban_hash_0123456789");
        // Unchanged.
        assert_eq!(text, "look at iban_hash_0123456789");
        // Nothing unmasked.
        assert_eq!(count, 0);
    }

    #[test]
    fn json_keeps_its_shape_and_only_strings_change() {
        // A masker.
        let masker = Masker::new(TEST_KEY);
        // Like a Bash tool's output.
        let tool_output = json!({"stdout": "server 10.99.1.5", "stderr": "", "interrupted": false, "isImage": false, "lines": [1, "user_name=alice"]});
        // Masked.
        let (masked, count) = masker.mask_json(tool_output.clone());
        // Two values.
        assert_eq!(count, 2);
        // The same fields.
        assert_eq!(masked.as_object().unwrap().keys().collect::<Vec<_>>(), tool_output.as_object().unwrap().keys().collect::<Vec<_>>());
        // Other values unchanged.
        assert_eq!(masked["interrupted"], false);
        // Numbers unchanged.
        assert_eq!(masked["lines"][0], 1);
        // Unmasked again, it is the original.
        assert_eq!(masker.unmask_json(masked).0, tool_output);
    }

    #[test]
    fn loopback_timestamps_and_non_card_numbers_are_not_masked() {
        // A masker.
        let masker = Masker::new(TEST_KEY);
        // Values that say nothing about anyone.
        let line = "listening on 127.0.0.1 and 0.0.0.0 at 1797058092123, id 1234567890123456";
        // Masked.
        let (masked_line, count) = masker.mask_text(line);
        // Nothing changed: 1234567890123456 fails the Luhn check.
        assert_eq!(masked_line, line);
        // Nothing counted.
        assert_eq!(count, 0);
    }

    #[test]
    fn a_card_number_is_masked() {
        // A masker.
        let masker = Masker::new(TEST_KEY);
        // A test card number that passes the Luhn check.
        let (masked_line, count) = masker.mask_text("card 4111111111111111 used");
        // Masked.
        assert!(masked_line.contains("card_hash_"));
        // Once.
        assert_eq!(count, 1);
    }

    #[test]
    fn a_username_in_a_path_is_masked() {
        // A masker.
        let masker = Masker::new(TEST_KEY);
        // A path from the ttk log.
        let (masked_line, _) = masker.mask_text("GET /obp/v5.1.0/users/provider/TTK%20BANKA1/username/alice.smith returned 200");
        // The username is gone.
        assert!(!masked_line.contains("alice.smith"));
        // The rest is kept.
        assert!(masked_line.contains("/username/user_hash_") && masked_line.ends_with(" returned 200"));
    }

    #[test]
    fn a_short_key_is_refused_and_a_long_one_used() {
        // Too short.
        assert!(key(Some("short")).is_err());
        // Long enough, used as given.
        assert_eq!(key(Some(TEST_KEY)).unwrap(), TEST_KEY);
    }

    #[tokio::test]
    async fn the_listener_refuses_an_address_other_machines_can_reach() {
        // Every interface is refused.
        assert!(bind("0.0.0.0:0").await.is_err());
        // Loopback is fine.
        assert!(bind("127.0.0.1:0").await.is_ok());
    }
}
