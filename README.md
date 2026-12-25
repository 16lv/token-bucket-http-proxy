# token-bucket-http-proxy

Python `asyncio` HTTP/1.1 reverse proxy that rate-limits clients per IP using a token bucket. Uses only the Python 3.11+ standard library at runtime (no Redis or third-party HTTP packages).

## Install

```bash
git clone https://github.com/16lv/token-bucket-http-proxy.git
cd token-bucket-http-proxy
python -m pip install -e ".[dev]"
```

## Usage

Proxy port `8080` to a local service on `127.0.0.1:9000` (burst of 5 requests, refill at 2 req/s):

```bash
token-bucket-proxy --upstream 127.0.0.1:9000 --port 8080 --rate 2 --burst 5
```

With module execution, health-check bypass, and a request body cap:

```bash
python -m token_bucket_proxy --upstream http://127.0.0.1:9000 --rate 10 --burst 20 --max-body-bytes 1048576 --exempt-path /health
```

Quick check from another terminal:

```bash
for i in $(seq 1 7); do curl -i -s http://127.0.0.1:8080/ | head -n 6; done
```

Requests past the burst get `HTTP/1.1 429 Too Many Requests` with `Retry-After` and JSON error details without touching the upstream. Allowed responses include `X-RateLimit-Limit`, `X-RateLimit-Remaining`, and `X-RateLimit-Reset`.

## How it works

### Token bucket (`src/token_bucket_proxy/limiter.py`)

Each bucket only stores its current float token balance and last refill timestamp. On `consume()`, it adds `max(0.0, clock() - _last_refill) * refill_rate` capped at `capacity`. When tokens run short, `(cost - _tokens) / refill_rate` gives the exact wait time for `Retry-After`. Passing a custom `clock` lets tests check timing without `time.sleep()`.

Client buckets are keyed by socket peer IP by default so callers cannot spoof `X-Forwarded-For` to bypass limits; pass `--trust-forwarded-for` only behind a trusted reverse proxy. Idle buckets expire after `--idle-ttl`.

### HTTP forwarding (`src/token_bucket_proxy/proxy.py`)

- Request headers are capped at `64 KiB` (`431`), and `Content-Length` bodies are capped by `--max-body-bytes` (`413`, default `1 MiB`) before buffering.
- `--exempt-path` can be passed more than once to skip rate limiting for routes like `/health`.
- Hop-by-hop headers are stripped, upstream connections use `Connection: close`, and unreachable or slow upstreams return `502 Bad Gateway` JSON.

## Scope and limitations

- Clear-text HTTP/1.1 with optional `Content-Length` bodies only. TLS termination and chunked request uploads (`501`) are left out to keep the framing code small.
- Bucket state lives in process memory, so multiple workers would need sticky routing or a shared store.

## Tests

Unit and loopback TCP tests run completely offline:

```bash
ruff check .
pytest -v
```
