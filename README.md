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

## Masking for Claude Code (local)

Gatey can hide identifiers from a model. Text goes in, and identifiers come back as hashes, such as `iban_hash_30ba5da780` or `host_hash_39df312ad3`. Later the hashes can be turned back into the real values. This works with Claude Code hooks, so when you ask Claude to read a log, the model sees hashes and never the real values. Your model traffic does not go through Gatey, so your Claude subscription and billing stay as they are.

### Quick start

```bash
cargo run --release -- mask                 # or: gatey mask. Listens on 127.0.0.1:8097
./claude-code-hooks/install.sh              # once: adds the two hooks to ~/.claude/settings.json
GATEY_MASK_URL=http://127.0.0.1:8097 claude # a Claude Code session with masking on
```

`gatey mask` needs nothing else: no OBP-API, Redis or settings. The first time it runs, it makes a random key and keeps it in `~/.config/gatey/mask-key`, which only you can read. So a value gets the same hash every time, from one run to the next. Claude Code sessions started without `GATEY_MASK_URL` are not masked, even with the hooks installed.

To try it without Claude Code:

```bash
curl -s http://127.0.0.1:8097/local/mask -H 'Content-Type: application/json' -d '"server 10.99.1.5, username: alice"'
curl -s http://127.0.0.1:8097/local/unmask -H 'Content-Type: application/json' -d '"server host_hash_39df312ad3"'
```

### What happens

- **After a tool runs** (Bash, Read, Grep): `mask-tool-output.sh` sends the output to `/local/mask`. The model gets the masked output, in the same shape.
- **Before a tool runs** (any tool): if Claude's input contains hashes, `unmask-tool-input.sh` sends it to `/local/unmask`. So `grep iban_hash_30ba5da780 app.log` searches for the real IBAN, and a file or Google Doc that Claude writes gets the real values.
- **If Gatey is not running,** the output is withheld rather than sent unmasked, and a tool input containing hashes is refused rather than run with them.

### What is masked

Email addresses, UUIDs (user, consent, payment and correlation ids), IBANs, IPv4 addresses (except 127.x and 0.0.0.0), card numbers that pass the Luhn check, usernames in `/username/NAME` paths, and the value after `username`, `user_name`, `sub`, `customer_number`, `account_number`, `phone`, `phone_number` or `mobile`. Other account numbers, names in free text and host names are not masked yet.

### Limits

- `POST /local/mask` and `POST /local/unmask` take any JSON and answer the same JSON with every string changed. They have no sign-in. They listen only on a loopback address, and never on Gatey's public port.
- Gatey keeps the hash-to-value table in memory only. After a restart, it can no longer unmask hashes it made before, although the same values still get the same hashes.
- Gatey logs how many values it masked, never the values.
- Text you type or paste into Claude Code is not masked. Point Claude at a file instead.
- Claude's replies on screen show the hashes. To see the real values, paste the text into `/local/unmask`.
- To run the masking endpoints alongside the rest of Gatey, set `GATEY_MASK_BIND` (and optionally `GATEY_MASK_KEY`).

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
| `GATEY_MASK_BIND` | No (off; `127.0.0.1:8097` for `gatey mask`) | The loopback address of the masking endpoints. Gatey refuses to start if it is not a loopback address. |
| `GATEY_MASK_KEY` | No (kept in `~/.config/gatey/mask-key`) | The secret key behind the masking hashes, at least 32 characters |
| `RUST_LOG` | No (`info`) | How much Gatey logs, for example `debug` |

Gatey logs one JSON line per event to standard output, and keeps the recent lines for the monitoring log cache. It never logs access tokens, API keys or client ids. It refers to apps by `consumer_id`.

## Seeing that it works

- **Its output.** Every model call is logged as a JSON line with its `consumer_id`, bank, model and tokens.
- **Status.** `http://localhost:8095/status` checks OBP-API, Redis and the model provider.
- **Log cache and Telemetry**, on the same machine only (`GATEY_MONITORING_BIND`, here `127.0.0.1:8098`):

  ```bash
  curl -s "http://127.0.0.1:8098/monitoring/log-cache/info?limit=10" | jq -r '.entries[].message'   # or warning, error, all
  curl -s http://127.0.0.1:8098/monitoring/telemetry | jq '.meters[] | select(.name == "gatey.http.requests")'
  ```

  The Telemetry counts and times requests by route, such as `/gatey/v1/messages`, and gives the uptime, memory and git commit. Senti reads both, as it does for OBP-Bank-Node.
- **Counters.** The tokens counted for each limit are in Redis:

  ```bash
  redis-cli --scan --pattern 'gatey:limit:*' | while read key; do echo "$key $(redis-cli get "$key")"; done
  ```

- **Who you are to Gatey.** `GET /gatey/v1/caller` with your OBP token says which Consumer Gatey sees, whether it may use Gatey, and its limits. A free test that reaches the model provider is `POST /gatey/v1/messages/count_tokens`.

To call Gatey from an app that uses an Anthropic SDK, set the SDK's base URL to Gatey's address followed by `/gatey`, and send your OBP access token as the bearer token. Opey does this when `GATEY_URL` is set.

## Tests

```bash
cargo test
```

## Licence

Copyright (C) 2026 TESOBE GmbH. AGPL-3.0. See [NOTICE](NOTICE) and [LICENSE](LICENSE).
