# token-bucket-http-proxy

An asynchronous HTTP/1.1 reverse proxy in Python (`asyncio`) that enforces per-client token-bucket rate limits before forwarding traffic upstream.

Designed to keep bursty HTTP traffic bounded without requiring external Redis infrastructure or blocking sleep timers.

## Features

- **Per-client token buckets**: continuous fractional refill using monotonic timestamps, allowing short bursts up to `--burst` while bounding steady-state throughput at `--rate`.
- **Standard rate-limit headers**: attaches `X-RateLimit-Limit`, `X-RateLimit-Remaining`, and `X-RateLimit-Reset` to proxied responses, returning `429 Too Many Requests` with `Retry-After` and JSON details when exhausted.
- **Spoof-resistant client identification**: keys buckets by socket peer IP by default, with an opt-in `--trust-forwarded-for` flag for deployments behind a trusted ingress.
- **Automatic idle cleanup**: periodically prunes inactive client buckets (`--idle-ttl`) so memory usage does not grow unboundedly across ephemeral callers.
- **Streaming HTTP/1.1 forwarding**: strips hop-by-hop headers, appends `X-Forwarded-For`, handles malformed requests (`400`) and unreachable upstreams (`502`), and streams response payloads cleanly.

## Technology Stack

- **Python >= 3.11** (standard library `asyncio`, `argparse`, `dataclasses`, `json`, `urllib.parse` — zero third-party runtime dependencies)
- **Pytest** and **Ruff** for verification and linting

## Installation

```bash
git clone https://github.com/16lv/token-bucket-http-proxy.git
cd token-bucket-http-proxy
python -m pip install -e ".[dev]"
```

## Usage

Forward port `8080` to a local backend on `127.0.0.1:9000` with a burst capacity of 5 requests and a steady refill rate of 2 requests/second:

```bash
token-bucket-proxy --upstream 127.0.0.1:9000 --port 8080 --rate 2 --burst 5
```

You can also invoke it directly via module mode, exempting health probes and capping request body sizes:

```bash
python -m token_bucket_proxy --upstream http://127.0.0.1:9000 --rate 10 --burst 20 --max-body-bytes 1048576 --exempt-path /health
```

Testing rate-limit enforcement from another terminal:

```bash
for i in $(seq 1 7); do curl -i -s http://127.0.0.1:8080/ | head -n 6; done
```

Once the 5-token burst is consumed faster than the 2 req/s refill interval, the sixth request immediately receives `HTTP/1.1 429 Too Many Requests` with `Retry-After: 1` without touching the upstream service.

## Technical Implementation

### Lazy Monotonic Refill (`src/token_bucket_proxy/limiter.py`)

Each `TokenBucket` records only two numbers: its current floating-point token balance and the timestamp of the last check (`_last_refill`). Whenever `consume()` runs:

1. `elapsed = max(0.0, clock() - _last_refill)`
2. `_tokens = min(capacity, _tokens + elapsed * refill_rate)`
3. If `_tokens >= cost`, the cost is deducted; otherwise `deficit / refill_rate` yields the exact sub-second `retry_after` duration.

Accepting an injectable monotonic `clock` means background refill threads are unnecessary and timing behaviour can be verified deterministically in milliseconds without `time.sleep()`.

### HTTP/1.1 Framing & Streaming (`src/token_bucket_proxy/proxy.py`)

- **Header and body limits**: request heads are capped at `64 KiB` (`431`) and `Content-Length` bodies are capped via `--max-body-bytes` (`413 Payload Too Large`, default `1 MiB`) before allocating buffers.
- **Exempt paths**: repeatable `--exempt-path` flags bypass bucket consumption for health checks (`/health`) cleanly.
- **Connection management**: upstream connections are opened with `Connection: close`, hop-by-hop headers are stripped, and upstream response headers have `X-RateLimit-*` values injected before response body chunks stream directly back to the client.
- **Resilience**: unreachable or timed-out upstreams return a structured `502 Bad Gateway` JSON response rather than dropping sockets silently.

## Project Structure

```text
token-bucket-http-proxy/
├── .github/workflows/ci.yml
├── pyproject.toml
├── requirements.txt
├── src/token_bucket_proxy/
│   ├── __init__.py
│   ├── __main__.py
│   ├── limiter.py
│   └── proxy.py
└── tests/
    └── test_proxy.py
```

## Testing

All unit and loopback TCP proxy tests run completely offline:

```bash
ruff check .
pytest -v
```

## Known Limitations & Scope

- Handles clear-text HTTP/1.1 requests with optional `Content-Length` bodies and `Connection: close` semantics; TLS termination and `Transfer-Encoding: chunked` request uploads (`501`) are intentionally left out of scope to keep the TCP framing loop straightforward.
- Token state lives in process memory; multi-worker horizontal deployments would need an external shared store or sticky load balancing per client IP.
