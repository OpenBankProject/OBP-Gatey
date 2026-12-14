// Gatey's own Resource Docs and Glossary items, in the shapes OBP-API uses.
// OBP-API's connector fetches these, caches them and serves them as the version GATEYv1, so API Explorer II, the Portal, OBP-MCP and agents find Gatey like any other OBP API.
// Every path starts with /gatey/v1/ and every Glossary title with "Gatey", so they can never replace OBP-API's own.

// The error messages each endpoint can give
use crate::errors;
// json! builds JSON values in place
use serde_json::{json, Value};

// The version name OBP-API lists Gatey's docs under, in OBP's form: the standard in capitals, then the version (like BGv1.3)
pub const API_VERSION: &str = "GATEYv1";
// The path every Gatey endpoint starts with
pub const PATH_PREFIX: &str = "/gatey/v1";

// One endpoint's documentation, as OBP-API's resource-docs endpoint gives it
// Clippy warns about more than 7 arguments; here each is one named field of the doc, so the warning is switched off for this function only
#[allow(clippy::too_many_arguments)]
fn resource_doc(function_name: &str, verb: &str, path: &str, summary: &str, description_markdown: &str, success_response_body: Value, error_messages: &[&str], tags: &[&str]) -> Value {
    // The full path, with Gatey's prefix in front
    let full_path = format!("{PATH_PREFIX}{path}");
    // Build the doc with the same field names OBP-API uses
    json!({
        // A unique id: the version and the function name
        "operation_id": format!("{API_VERSION}-{function_name}"),
        // Which version and function serve it
        "implemented_by": { "version": API_VERSION, "function": function_name },
        // GET, POST and so on
        "request_verb": verb,
        // The path as callers use it
        "request_url": full_path,
        // The same path, as OBP-API also gives it
        "specified_url": full_path,
        // A one-line title
        "summary": summary,
        // The description; OBP-API gives HTML here, plain text is valid HTML too
        "description": description_markdown,
        // The description as Markdown
        "description_markdown": description_markdown,
        // An example of a successful answer
        "success_response_body": success_response_body,
        // The errors it can give
        "error_response_bodies": error_messages,
        // Tags for grouping in API Explorer II
        "tags": tags,
        // Gatey's endpoints are not featured on OBP's front pages
        "is_featured": false,
        // Nothing special to say
        "special_instructions": "",
        // Gatey does not use OBP-API's connector methods
        "connector_methods": [],
        // No Roles are needed for these endpoints yet
        "roles": [],
    })
}

// A doc with an example request body added
fn with_request_body(mut doc: Value, example_request_body: Value) -> Value {
    // Add the example under OBP-API's field name
    doc["example_request_body"] = example_request_body;
    // The doc, now with its example
    doc
}

// All of Gatey's Resource Docs, with the address callers reach Gatey at
pub fn resource_docs(public_url: &str) -> Value {
    // The list of documented endpoints
    let docs = vec![
        // GET /gatey/v1/root
        resource_doc(
            // The handler's name
            "getRoot",
            // The verb
            "GET",
            // The path after the prefix
            "/root",
            // The title
            "Get Gatey Root",
            // What it does
            "Returns Gatey's name and version. No authentication is needed. See the Glossary item Gatey.",
            // An example answer
            json!({ "name": "Gatey", "description": "Gatey, the OBP AI Gateway", "version": "0.1.0" }),
            // It cannot fail in a way the caller can act on
            &[],
            // Its tag
            &["Gatey"],
        ),
        // GET /gatey/v1/caller
        resource_doc(
            // The handler's name
            "getCaller",
            // The verb
            "GET",
            // The path after the prefix
            "/caller",
            // The title
            "Get Caller",
            // What it does
            "Returns who Gatey sees calling, and what they may do through Gatey in requests that name no bank. Gatey asks OBP-API with the caller's own OBP access token; it has no keys of its own. Send `Authorization: Bearer <OBP access token>`.\n\nThe answer gives the OBP Consumer (`consumer_id`, `consumer_name`) and, when a person is behind the call, the OBP User (`user_id`). `can_use_gatey` says whether the caller holds the Role CanUseGatey at `SYS`. `limits` are the limits that apply now, and `cost_currency` is the currency cost limits are counted in. See the Glossary items Gatey: Who Is Calling and Gatey Access and Limits.",
            // An example answer
            json!({ "consumer_id": "7uy8a7e4-6d02-40e3-a129-0b2bf89de8uh", "consumer_name": "Opey", "user_id": "9ca9a7e4-6d02-40e3-a129-0b2bf89de9b1", "application_only": false, "bank_id": "SYS", "can_use_gatey": true, "cost_currency": "EUR", "limits": [{ "gatey_limit_id": "1f3c0a2e-6d02-40e3-a129-0b2bf89de9b1", "unit": "tokens", "model_group": null, "per_minute": 10000, "per_hour": 100000, "per_day": -1, "per_month": -1, "max_concurrent_streams": 2 }] }),
            // The errors it can give
            &[errors::NO_TOKEN, errors::TOKEN_REJECTED, errors::OBP_API_UNAVAILABLE],
            // Its tag
            &["Gatey"],
        ),
        // GET /gatey/v1/banks/BANK_ID/caller
        resource_doc(
            // The handler's name
            "getCallerAtBank",
            // The verb
            "GET",
            // The path after the prefix
            "/banks/BANK_ID/caller",
            // The title
            "Get Caller at Bank",
            // What it does
            "Returns who Gatey sees calling, and what they may do through Gatey in requests about the bank BANK_ID. It is the same as Get Caller, for one bank. `can_use_gatey` says whether the caller holds CanUseGatey at that bank. `limits` are the limits that apply there. A Role held at `SYS` does not cover a bank. See the Glossary item Gatey Access and Limits.",
            // An example answer
            json!({ "consumer_id": "7uy8a7e4-6d02-40e3-a129-0b2bf89de8uh", "consumer_name": "Opey", "user_id": "9ca9a7e4-6d02-40e3-a129-0b2bf89de9b1", "application_only": false, "bank_id": "gh.29.uk", "can_use_gatey": true, "cost_currency": "EUR", "limits": [{ "gatey_limit_id": "1f3c0a2e-6d02-40e3-a129-0b2bf89de9b1", "unit": "tokens", "model_group": null, "per_minute": 10000, "per_hour": 100000, "per_day": -1, "per_month": -1, "max_concurrent_streams": 2 }] }),
            // The errors it can give
            &[errors::NO_TOKEN, errors::TOKEN_REJECTED, errors::INVALID_BANK_ID, errors::BANK_NOT_FOUND, errors::OBP_API_UNAVAILABLE],
            // Its tag
            &["Gatey"],
        ),
        // POST /gatey/v1/messages
        with_request_body(
            // The doc
            resource_doc(
                // The handler's name
                "createMessage",
                // The verb
                "POST",
                // The path after the prefix
                "/messages",
                // The title
                "Create Message",
                // What it does
                "Calls a model, for a request that names no bank. The body is a request for Anthropic's Messages API. It is passed on unchanged, and so is Anthropic's answer. The answer is a whole message, or Server-Sent Events when the request sets `stream: true`. Send your OBP access token as `Authorization: Bearer <OBP access token>`. Gatey calls the model with its own Anthropic API key, so you need no key of your own. Your OBP token is never passed on. You may send `anthropic-version` and `anthropic-beta` headers; they are passed on.\n\nBefore the call, Gatey asks OBP-API whether you may use Gatey, and which limits apply. For a request that names no bank, you need the Role CanUseGatey at `SYS`. A limit with a model group applies to the models whose id starts with it. The call is refused if a token limit is already reached in any period. It is also refused if you would stream more answers at the same time than a limit allows. When the answer is over, its tokens (input, cache and output together) are added to your counters. See the Glossary item Gatey: Model Calls.",
                // An example answer
                json!({ "id": "msg_01XFDUDYJgAACzvnptvVoYEL", "type": "message", "role": "assistant", "model": "claude-opus-5-5", "content": [{ "type": "text", "text": "An OBP Consumer is an application registered with OBP-API." }], "stop_reason": "end_turn", "usage": { "input_tokens": 14, "output_tokens": 12 } }),
                // The errors it can give
                &[errors::NO_TOKEN, errors::TOKEN_REJECTED, errors::OBP_API_UNAVAILABLE, errors::CANNOT_USE_GATEY, errors::INVALID_REQUEST_BODY, errors::REQUEST_TOO_LARGE, errors::REQUEST_TOO_SLOW,errors::LIMIT_REACHED, errors::COST_NOT_COUNTED, errors::COUNTERS_UNAVAILABLE, errors::MODELS_NOT_SET_UP, errors::MODELS_UNAVAILABLE, errors::MODEL_ACCOUNT_REFUSED, errors::MODEL_PROVIDER_BUSY, errors::MODEL_PROVIDER_FAILED],
                // Its tags
                &["Gatey", "Model Calls"],
            ),
            // An example request
            json!({ "model": "claude-opus-5-5", "max_tokens": 1024, "messages": [{ "role": "user", "content": "What is an OBP Consumer?" }] }),
        ),
        // POST /gatey/v1/banks/BANK_ID/messages
        with_request_body(
            // The doc
            resource_doc(
                // The handler's name
                "createMessageAtBank",
                // The verb
                "POST",
                // The path after the prefix
                "/banks/BANK_ID/messages",
                // The title
                "Create Message at Bank",
                // What it does
                "Calls a model, for a request about the bank BANK_ID. The body is a request for Anthropic's Messages API. It is passed on unchanged, and so is Anthropic's answer. The answer is a whole message, or Server-Sent Events when the request sets `stream: true`. Send your OBP access token as `Authorization: Bearer <OBP access token>`. Gatey calls the model with its own Anthropic API key, so you need no key of your own. Your OBP token is never passed on. You may send `anthropic-version` and `anthropic-beta` headers; they are passed on.\n\nBefore the call, Gatey asks OBP-API whether you may use Gatey at that bank, and which limits apply. You need the Role CanUseGatey at BANK_ID. A Role held at `SYS` does not cover a bank. Limits for that bank, and limits for every bank, apply. A limit with a model group applies to the models whose id starts with it. The call is refused if a token limit is already reached in any period. It is also refused if you would stream more answers at the same time than a limit allows. When the answer is over, its tokens (input, cache and output together) are added to your counters. See the Glossary item Gatey: Model Calls.",
                // An example answer
                json!({ "id": "msg_01XFDUDYJgAACzvnptvVoYEL", "type": "message", "role": "assistant", "model": "claude-opus-5-5", "content": [{ "type": "text", "text": "An OBP Consumer is an application registered with OBP-API." }], "stop_reason": "end_turn", "usage": { "input_tokens": 14, "output_tokens": 12 } }),
                // The errors it can give
                &[errors::NO_TOKEN, errors::TOKEN_REJECTED, errors::OBP_API_UNAVAILABLE, errors::CANNOT_USE_GATEY, errors::INVALID_REQUEST_BODY, errors::REQUEST_TOO_LARGE, errors::REQUEST_TOO_SLOW,errors::LIMIT_REACHED, errors::COST_NOT_COUNTED, errors::COUNTERS_UNAVAILABLE, errors::MODELS_NOT_SET_UP, errors::MODELS_UNAVAILABLE, errors::MODEL_ACCOUNT_REFUSED, errors::MODEL_PROVIDER_BUSY, errors::MODEL_PROVIDER_FAILED, errors::INVALID_BANK_ID, errors::BANK_NOT_FOUND],
                // Its tags
                &["Gatey", "Model Calls"],
            ),
            // An example request
            json!({ "model": "claude-opus-5-5", "max_tokens": 1024, "messages": [{ "role": "user", "content": "What is an OBP Consumer?" }] }),
        ),
        // POST /gatey/v1/messages/count_tokens
        with_request_body(
            // The doc
            resource_doc(
                // The handler's name
                "countMessageTokens",
                // The verb
                "POST",
                // The path after the prefix
                "/messages/count_tokens",
                // The title
                "Count Message Tokens",
                // What it does
                "Counts the input tokens of a request for Anthropic's Messages API, for a request that names no bank. The body is the same as for Create Message, and Anthropic's answer is passed on unchanged. No model is called. Send your OBP access token as `Authorization: Bearer <OBP access token>`. Gatey asks Anthropic with its own API key, and your OBP token is never passed on.\n\nYou need the Role CanUseGatey at `SYS`. A token count costs nothing, so no limit is checked and nothing is added to your counters. See the Glossary item Gatey: Model Calls.",
                // An example answer
                json!({ "input_tokens": 14 }),
                // The errors it can give
                &[errors::NO_TOKEN, errors::TOKEN_REJECTED, errors::OBP_API_UNAVAILABLE, errors::CANNOT_USE_GATEY, errors::INVALID_REQUEST_BODY, errors::REQUEST_TOO_LARGE, errors::REQUEST_TOO_SLOW,errors::MODELS_NOT_SET_UP, errors::MODELS_UNAVAILABLE, errors::MODEL_ACCOUNT_REFUSED, errors::MODEL_PROVIDER_BUSY, errors::MODEL_PROVIDER_FAILED],
                // Its tags
                &["Gatey", "Model Calls"],
            ),
            // An example request
            json!({ "model": "claude-opus-5-5", "messages": [{ "role": "user", "content": "What is an OBP Consumer?" }] }),
        ),
        // POST /gatey/v1/banks/BANK_ID/messages/count_tokens
        with_request_body(
            // The doc
            resource_doc(
                // The handler's name
                "countMessageTokensAtBank",
                // The verb
                "POST",
                // The path after the prefix
                "/banks/BANK_ID/messages/count_tokens",
                // The title
                "Count Message Tokens at Bank",
                // What it does
                "Counts the input tokens of a request for Anthropic's Messages API, for a request about the bank BANK_ID. The body is the same as for Create Message at Bank, and Anthropic's answer is passed on unchanged. No model is called. Send your OBP access token as `Authorization: Bearer <OBP access token>`. Gatey asks Anthropic with its own API key, and your OBP token is never passed on.\n\nYou need the Role CanUseGatey at BANK_ID. A Role held at `SYS` does not cover a bank. A token count costs nothing, so no limit is checked and nothing is added to your counters. See the Glossary item Gatey: Model Calls.",
                // An example answer
                json!({ "input_tokens": 14 }),
                // The errors it can give
                &[errors::NO_TOKEN, errors::TOKEN_REJECTED, errors::OBP_API_UNAVAILABLE, errors::CANNOT_USE_GATEY, errors::INVALID_REQUEST_BODY, errors::REQUEST_TOO_LARGE, errors::REQUEST_TOO_SLOW,errors::MODELS_NOT_SET_UP, errors::MODELS_UNAVAILABLE, errors::MODEL_ACCOUNT_REFUSED, errors::MODEL_PROVIDER_BUSY, errors::MODEL_PROVIDER_FAILED, errors::INVALID_BANK_ID, errors::BANK_NOT_FOUND],
                // Its tags
                &["Gatey", "Model Calls"],
            ),
            // An example request
            json!({ "model": "claude-opus-5-5", "messages": [{ "role": "user", "content": "What is an OBP Consumer?" }] }),
        ),
        // GET /gatey/v1/resource-docs
        resource_doc(
            // The handler's name
            "getResourceDocs",
            // The verb
            "GET",
            // The path after the prefix
            "/resource-docs",
            // The title
            "Get Gatey Resource Docs",
            // What it does
            "Returns the documentation of Gatey's endpoints, in the shape of OBP-API's resource docs. OBP-API fetches and caches it, and serves it as the version GATEYv1. `served_at` is where Gatey's endpoints are called.",
            // A shortened example answer
            json!({ "served_at": "https://gatey.example.com", "resource_docs": [] }),
            // It cannot fail in a way the caller can act on
            &[],
            // Its tag
            &["Gatey", "Documentation"],
        ),
        // GET /gatey/v1/glossary
        resource_doc(
            // The handler's name
            "getGlossary",
            // The verb
            "GET",
            // The path after the prefix
            "/glossary",
            // The title
            "Get Gatey Glossary",
            // What it does
            "Returns Gatey's Glossary items, in the shape of OBP-API's Glossary. OBP-API fetches and caches them and serves them with its own. Every title starts with Gatey.",
            // A shortened example answer
            json!({ "glossary_items": [] }),
            // It cannot fail in a way the caller can act on
            &[],
            // Its tag
            &["Gatey", "Documentation"],
        ),
    ];
    // The whole answer: where Gatey is, the docs, and a count like OBP-API's meta
    json!({
        // The address to call Gatey's endpoints at (API Explorer II's Try It and OBP-MCP use this, not OBP-API's host)
        "served_at": public_url,
        // The docs
        "resource_docs": docs,
        // How many there are
        "meta": { "count": docs.len() },
    })
}

// One Glossary item, in the shape OBP-API's Glossary uses
fn glossary_item(title: &str, markdown: &str) -> Value {
    // OBP-API gives the description as Markdown and as HTML; plain paragraphs are given as both
    json!({ "title": title, "description": { "markdown": markdown, "html": markdown } })
}

// All of Gatey's Glossary items
pub fn glossary() -> Value {
    // The list of items
    let items = vec![
        // The overview, which other docs link to
        glossary_item(
            // Its title
            "Gatey",
            // Its text
            "Gatey, the OBP AI Gateway, sits between apps or agents and AI models. OBP-API decides who may use it and how much; Gatey carries the traffic. Callers use their existing OBP access token: Gatey has no keys of its own. Gatey's endpoints start with /gatey/v1/ and are served at the address given as served_at in its Resource Docs, not at OBP-API's host.",
        ),
        // How Gatey identifies a caller
        glossary_item(
            // Its title
            "Gatey: Who Is Calling",
            // Its text
            "Gatey works out every caller from their OBP access token, by asking OBP-API's Get My Gatey Access (GET /obp/v7.0.0/banks/BANK_ID/my/gatey-access) with that token. One answer gives the OBP Consumer (consumer_id), which is always known. It also gives the OBP User (user_id) when a person is behind the call. There is no User when an app acts as itself, for example with client credentials. The same answer says whether the caller holds the Role CanUseGatey, and gives the limits that apply. The bank comes from the request's path. A request that names no bank is checked at SYS. GET /gatey/v1/caller and GET /gatey/v1/banks/BANK_ID/caller show a caller what Gatey sees.",
        ),
        // How model calls work
        glossary_item(
            // Its title
            "Gatey: Model Calls",
            // Its text
            "Gatey calls models for apps and agents. Today it calls Anthropic's models, in the shape of Anthropic's Messages API. POST /gatey/v1/messages is for requests that name no bank. POST /gatey/v1/banks/BANK_ID/messages is for requests about one bank. The request and the answer pass through unchanged, streamed or whole, except for one field. The caller sends their own OBP access token. Gatey calls the model with its own Anthropic API key, so callers need no key, and their OBP token never leaves Gatey.\n\nEvery bank and app shares Gatey's Anthropic key, so Gatey tells Anthropic which caller each model call is for. It sets metadata.user_id to a keyed hash (HMAC-SHA256) of the caller's consumer_id, replacing anything the caller sent there. Anthropic never sees the consumer_id or any token, and only whoever holds Gatey's masking key (GATEY_MASK_KEY) can link the value to a Consumer. The same Consumer always gets the same value while the key stays the same, so copies of Gatey that serve the same callers should share GATEY_MASK_KEY. If one caller breaks Anthropic's usage policy, Anthropic can then act on that caller rather than on the whole key.\n\nBefore each call Gatey asks OBP-API whether the caller holds CanUseGatey at that bank (or at SYS), and which limits apply. Gatey counts tokens itself, in Redis, per minute, hour, day and calendar month (UTC). Input, cache and output tokens all count. A call is refused when a limit is already reached, so one call can take a counter past its value. A limit can also say how many answers may be streamed at the same time. Gatey does not count cost yet, so it refuses a call when a cost limit applies, rather than risk going past it. Every call is logged with its Consumer, bank, model and tokens.\n\nTo count a request's input tokens without calling a model, use POST /gatey/v1/messages/count_tokens (or the same under /gatey/v1/banks/BANK_ID/). It needs CanUseGatey like a model call, but it costs nothing, so no limit is checked or counted. An app using an Anthropic SDK can call Gatey by setting the SDK's base URL to Gatey's address followed by /gatey, and sending its OBP access token as the bearer token.",
        ),
    ];
    // The whole answer, as OBP-API gives its Glossary
    json!({ "glossary_items": items })
}

// Tests that keep Gatey's docs inside their own namespace
#[cfg(test)]
mod tests {
    // Use the functions above
    use super::*;

    // Every documented path starts with /gatey/v1/, which OBP-API's connector also checks
    #[test]
    fn every_path_is_in_gateys_namespace() {
        // Build the docs with any address
        let docs = resource_docs("http://localhost:8095");
        // Look at each doc
        for doc in docs["resource_docs"].as_array().unwrap() {
            // Its path must start with Gatey's prefix and a slash
            assert!(doc["request_url"].as_str().unwrap().starts_with("/gatey/v1/"));
        }
    }

    // Every Glossary title starts with Gatey
    #[test]
    fn every_glossary_title_starts_with_gatey() {
        // Build the Glossary
        let glossary_answer = glossary();
        // Look at each item
        for item in glossary_answer["glossary_items"].as_array().unwrap() {
            // Its title must start with Gatey
            assert!(item["title"].as_str().unwrap().starts_with("Gatey"));
        }
    }
}
