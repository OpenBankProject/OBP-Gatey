# OBP-Gatey

Gatey, the OBP AI Gateway, sits between apps or agents and AI models. OBP-API decides who may use it and how much; Gatey carries the traffic.

## How it fits with OBP-API

- **No keys of its own.** Callers send the OBP access token they already have. Gatey asks OBP-API which Consumer the token belongs to and, when a person is behind the call, which User. The bank a request is for comes from its path.
- **Permissions and limits live in OBP-API.** For every request Gatey asks OBP-API's Get My Gatey Access (`GET /obp/v7.0.0/banks/BANK_ID/my/gatey-access`) with the caller's own token. The answer says who is calling, whether they hold the Role CanUseGatey at that bank (or at `SYS` for requests that name no bank), and their limits in tokens or cost, per minute, hour, day and month. Gatey keeps the counters itself, in Redis.
- **Gatey's key, not the caller's.** Gatey calls the models with its own Anthropic API key. The caller's OBP token never leaves Gatey.
- **Its own namespace.** Every Gatey endpoint starts with `/gatey/v1/`, and every Glossary item it serves starts with "Gatey".
- **Documented like any OBP API.** Gatey serves its own Resource Docs and Glossary items in OBP-API's shapes. OBP-API fetches and caches them and serves them as the version `GATEYv1`, so API Explorer II, the Portal, OBP-MCP and agents find Gatey's endpoints the same way as OBP-API's. The Resource Docs give `served_at`, the address Gatey's endpoints are called at.

## What works so far

| Endpoint | What it does |
|---|---|
| `GET /gatey/v1/root` | Gatey's version and the OBP-API it uses |
| `GET /gatey/v1/caller` | Who Gatey sees calling (`consumer_id`, `consumer_name` and, if a person is behind the call, `user_id`), whether they may use Gatey in requests that name no bank, and the limits that apply |
| `GET /gatey/v1/banks/BANK_ID/caller` | The same, for requests about one bank |
| `POST /gatey/v1/messages` | Calls an Anthropic model, for a request that names no bank (needs CanUseGatey at `SYS`). The body and the answer are Anthropic's Messages API, streamed or whole, passed on unchanged. |
| `POST /gatey/v1/banks/BANK_ID/messages` | The same, for a request about one bank (needs CanUseGatey at BANK_ID) |
| `POST /gatey/v1/messages/count_tokens`, `POST /gatey/v1/banks/BANK_ID/messages/count_tokens` | Counts a request's input tokens, as Anthropic's count_tokens does. It needs CanUseGatey like a model call, but calls no model, costs nothing, and checks and counts no limit. |
| `GET /gatey/v1/resource-docs` | Gatey's Resource Docs, with `served_at` |
| `GET /gatey/v1/glossary` | Gatey's Glossary items |
| `GET /status` | Readiness, in the same format as OBP-API's: version, git commit, uptime, and checks of OBP-API, Redis and the model provider. HTML in a browser, JSON with `Accept: application/json`. It answers 503 when OBP-API or Redis cannot be reached. |
| `GET /health`, `GET /alive` | Liveness: they answer whenever Gatey runs, touching nothing else |
| `GET /monitoring/log-cache/{level}`, `GET /monitoring/telemetry` | Gatey's recent log lines and how it is running, in OBP-API's shape, for Senti. They have no sign-in, so they are served only on their own loopback address (`GATEY_MONITORING_BIND`), never on Gatey's public port. |

## Limits

Gatey checks the limits OBP-API gives it before each model call, and counts tokens in Redis afterwards:

- A token limit counts input, cache and output tokens together, per minute, hour, day and calendar month (UTC).
- A call is refused (429) when a limit that applies is already reached in any period. The tokens of a call are added when its answer is complete, so one call can take a counter past its value.
- A limit can say how many answers may be streamed at the same time. A stream's place is given back when it ends, or when the caller goes away.
- A limit with a model group, such as `claude-haiku`, applies to the models whose id starts with it.
- Cost limits are not counted yet. A call that a cost limit applies to is refused (403), rather than risk going past the limit.
- Without Redis no limit can be checked, so model calls are refused (503).

Every model call is logged with its `consumer_id`, bank, model and tokens.

## Running it

You need Rust (stable), a running OBP-API with the v7.0.0 Gatey endpoints, and Redis. For model calls you also need an Anthropic API key.

```bash
cp .env.example .env    # then edit it
set -a; . ./.env; set +a
cargo run
```

Check it:

```bash
curl http://localhost:8095/gatey/v1/root
curl -H "Accept: application/json" http://localhost:8095/status
curl -H "Authorization: Bearer $OBP_ACCESS_TOKEN" http://localhost:8095/gatey/v1/caller
curl -H "Authorization: Bearer $OBP_ACCESS_TOKEN" http://localhost:8095/gatey/v1/messages \
  -d '{"model": "claude-opus-5-5", "max_tokens": 1024, "messages": [{"role": "user", "content": "Hello"}]}'
```

## Settings

| Environment variable | Required | Meaning |
|---|---|---|
| `GATEY_OBP_API_HOST` | Yes | Where OBP-API is, for example `http://localhost:8080` |
| `GATEY_PORT` | No (8095) | The port Gatey listens on |
| `GATEY_PUBLIC_URL` | No (`http://localhost:GATEY_PORT`) | Where callers reach Gatey from outside; given as `served_at` |
| `GATEY_ANTHROPIC_API_KEY` | For model calls | Gatey's own Anthropic API key. Without it, model calls answer 503. Keep it in `.env`, which git ignores. |
| `GATEY_ANTHROPIC_URL` | No (`https://api.anthropic.com`) | Where the Anthropic API is |
| `GATEY_ANTHROPIC_VERSION` | No (`2026-10-21`) | The `anthropic-version` sent when the caller sends none |
| `GATEY_REDIS_URL` | No (`redis://127.0.0.1:6379`) | Where Redis is, for the counters |
| `GATEY_MONITORING_BIND` | No (off) | The loopback address of the monitoring endpoints, such as `127.0.0.1:8098`. Gatey refuses to start if it is not a loopback address. |
| `RUST_LOG` | No (`info`) | How much Gatey logs, for example `debug` |

Gatey logs one JSON line per event to standard output, and keeps the recent lines for the monitoring log cache. It never logs access tokens, API keys or client ids. It refers to apps by `consumer_id`.

## Tests

```bash
cargo test
```

## Licence

Copyright (C) 2026 TESOBE GmbH. AGPL-3.0. See [NOTICE](NOTICE) and [LICENSE](LICENSE).
