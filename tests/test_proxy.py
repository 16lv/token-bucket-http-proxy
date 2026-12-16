"""Unit and offline loopback integration tests for token-bucket-http-proxy."""

from __future__ import annotations

import asyncio
import json
import socket

import pytest

from token_bucket_proxy import (
    RateLimiterRegistry,
    RateLimitingProxyServer,
    TokenBucket,
    parse_upstream,
)
from token_bucket_proxy.proxy import main


class FakeClock:
    """Deterministic monotonic clock for testing token refill without sleeps."""

    def __init__(self, initial: float = 100.0) -> None:
        self.now = initial

    def __call__(self) -> float:
        return self.now

    def advance(self, seconds: float) -> None:
        self.now += seconds


async def _send_raw_http(port: int, payload: bytes) -> tuple[int, dict[str, str], bytes]:
    reader, writer = await asyncio.open_connection("127.0.0.1", port)
    try:
        writer.write(payload)
        await writer.drain()
        raw = await asyncio.wait_for(reader.read(), timeout=3.0)
    finally:
        writer.close()
        await writer.wait_closed()

    head_bytes, body = raw.split(b"\r\n\r\n", 1)
    lines = head_bytes.decode("latin-1").split("\r\n")
    status_code = int(lines[0].split(" ", 2)[1])
    headers: dict[str, str] = {}
    for line in lines[1:]:
        name, val = line.split(":", 1)
        headers[name.strip().lower()] = val.strip()
    return status_code, headers, body


def _unused_local_port() -> int:
    with socket.socket(socket.AF_INET, socket.SOCK_STREAM) as sock:
        sock.bind(("127.0.0.1", 0))
        return int(sock.getsockname()[1])


def test_token_bucket_burst_and_deterministic_refill() -> None:
    clock = FakeClock()
    bucket = TokenBucket(refill_rate=2.0, capacity=3, clock=clock)

    assert [bucket.consume().remaining for _ in range(3)] == [2, 1, 0]

    denied = bucket.consume()
    assert denied.allowed is False
    assert denied.remaining == 0
    assert denied.retry_after == pytest.approx(0.5)
    assert denied.headers()["Retry-After"] == "1"

    clock.advance(0.25)
    still_denied = bucket.consume()
    assert still_denied.allowed is False
    assert still_denied.retry_after == pytest.approx(0.25)

    clock.advance(0.25)
    allowed_again = bucket.consume()
    assert allowed_again.allowed is True
    assert allowed_again.remaining == 0

    clock.advance(10.0)
    assert bucket.available_tokens() == pytest.approx(3.0)


def test_token_bucket_validates_inputs() -> None:
    with pytest.raises(ValueError):
        TokenBucket(refill_rate=0.0, capacity=5)
    with pytest.raises(ValueError):
        TokenBucket(refill_rate=5.0, capacity=0)

    bucket = TokenBucket(refill_rate=5.0, capacity=2)
    with pytest.raises(ValueError):
        bucket.consume(cost=3.0)


def test_registry_isolates_clients_and_prunes_idle() -> None:
    clock = FakeClock()
    registry = RateLimiterRegistry(refill_rate=1.0, capacity=1, clock=clock)

    assert registry.check("10.0.0.1").allowed is True
    assert registry.check("10.0.0.1").allowed is False
    assert registry.check("10.0.0.2").allowed is True
    assert registry.active_clients == 2

    clock.advance(25.0)
    assert registry.check("10.0.0.2").allowed is True

    evicted = registry.prune_idle(max_idle_seconds=10.0)
    assert evicted == 1
    assert registry.active_clients == 1


def test_proxy_forwards_requests_and_returns_429_when_exhausted() -> None:
    async def run() -> None:
        seen_requests: list[tuple[str, str, bytes]] = []

        async def fake_upstream(reader: asyncio.StreamReader, writer: asyncio.StreamWriter) -> None:
            try:
                head = await reader.readuntil(b"\r\n\r\n")
                first_line = head.split(b"\r\n", 1)[0].decode("latin-1")
                content_len = 0
                for raw_line in head[:-4].split(b"\r\n")[1:]:
                    decoded = raw_line.decode("latin-1")
                    if decoded.lower().startswith("content-length:"):
                        content_len = int(decoded.split(":", 1)[1].strip())
                body = await reader.readexactly(content_len) if content_len else b""
                seen_requests.append((first_line, head.decode("latin-1"), body))
                payload = json.dumps({"ok": True, "hits": len(seen_requests)}).encode("utf-8")
                response = (
                    b"HTTP/1.1 200 OK\r\nContent-Type: application/json\r\n"
                    + f"Content-Length: {len(payload)}\r\n\r\n".encode("latin-1")
                    + payload
                )
                writer.write(response)
                await writer.drain()
            finally:
                writer.close()
                await writer.wait_closed()

        upstream = await asyncio.start_server(fake_upstream, "127.0.0.1", 0)
        upstream_port = int(upstream.sockets[0].getsockname()[1])

        clock = FakeClock()
        limiter = RateLimiterRegistry(refill_rate=2.0, capacity=2, clock=clock)

        try:
            async with RateLimitingProxyServer(
                "127.0.0.1",
                upstream_port,
                port=0,
                idle_ttl=0,
                limiter=limiter,
            ) as proxy:
                req_post = (
                    b"POST /items HTTP/1.1\r\nHost: localhost\r\nContent-Length: 5\r\n\r\nhello"
                )
                req_get = b"GET /health HTTP/1.1\r\nHost: localhost\r\n\r\n"

                s1, h1, b1 = await _send_raw_http(proxy.listen_port, req_post)
                s2, h2, b2 = await _send_raw_http(proxy.listen_port, req_get)
                s3, h3, b3 = await _send_raw_http(proxy.listen_port, req_get)

                assert s1 == 200
                assert h1["x-ratelimit-limit"] == "2"
                assert h1["x-ratelimit-remaining"] == "1"
                assert json.loads(b1)["hits"] == 1

                assert s2 == 200
                assert h2["x-ratelimit-remaining"] == "0"
                assert json.loads(b2)["hits"] == 2

                assert s3 == 429
                assert h3["x-ratelimit-remaining"] == "0"
                assert h3["retry-after"] == "1"
                assert json.loads(b3)["error"] == "rate_limit_exceeded"

                assert len(seen_requests) == 2
                assert seen_requests[0][2] == b"hello"
                assert "X-Forwarded-For: 127.0.0.1" in seen_requests[0][1]
                assert proxy.stats.allowed_requests == 2
                assert proxy.stats.rejected_requests == 1
        finally:
            upstream.close()
            await upstream.wait_closed()

    asyncio.run(run())


def test_proxy_trust_forwarded_for_controls_client_key() -> None:
    async def run() -> None:
        async def ok_upstream(reader: asyncio.StreamReader, writer: asyncio.StreamWriter) -> None:
            await reader.readuntil(b"\r\n\r\n")
            writer.write(b"HTTP/1.1 204 No Content\r\nContent-Length: 0\r\n\r\n")
            await writer.drain()
            writer.close()
            await writer.wait_closed()

        upstream = await asyncio.start_server(ok_upstream, "127.0.0.1", 0)
        upstream_port = int(upstream.sockets[0].getsockname()[1])

        try:
            clock = FakeClock()
            trusted_limiter = RateLimiterRegistry(refill_rate=1.0, capacity=1, clock=clock)
            async with RateLimitingProxyServer(
                "127.0.0.1",
                upstream_port,
                port=0,
                idle_ttl=0,
                trust_forwarded_for=True,
                limiter=trusted_limiter,
            ) as proxy:
                r1 = b"GET / HTTP/1.1\r\nHost: localhost\r\nX-Forwarded-For: 198.51.100.10\r\n\r\n"
                r2 = b"GET / HTTP/1.1\r\nHost: localhost\r\nX-Forwarded-For: 198.51.100.11\r\n\r\n"

                assert (await _send_raw_http(proxy.listen_port, r1))[0] == 204
                assert (await _send_raw_http(proxy.listen_port, r2))[0] == 204
                assert (await _send_raw_http(proxy.listen_port, r1))[0] == 429

            untrusted_limiter = RateLimiterRegistry(refill_rate=1.0, capacity=1, clock=clock)
            async with RateLimitingProxyServer(
                "127.0.0.1",
                upstream_port,
                port=0,
                idle_ttl=0,
                trust_forwarded_for=False,
                limiter=untrusted_limiter,
            ) as proxy:
                r1 = b"GET / HTTP/1.1\r\nHost: localhost\r\nX-Forwarded-For: 198.51.100.10\r\n\r\n"
                r2 = b"GET / HTTP/1.1\r\nHost: localhost\r\nX-Forwarded-For: 198.51.100.11\r\n\r\n"

                assert (await _send_raw_http(proxy.listen_port, r1))[0] == 204
                assert (await _send_raw_http(proxy.listen_port, r2))[0] == 429
        finally:
            upstream.close()
            await upstream.wait_closed()

    asyncio.run(run())


def test_proxy_returns_502_when_upstream_unavailable() -> None:
    async def run() -> None:
        closed_port = _unused_local_port()
        clock = FakeClock()
        limiter = RateLimiterRegistry(refill_rate=5.0, capacity=5, clock=clock)

        async with RateLimitingProxyServer(
            "127.0.0.1",
            closed_port,
            port=0,
            idle_ttl=0,
            upstream_timeout=1.0,
            limiter=limiter,
        ) as proxy:
            status, headers, body = await _send_raw_http(
                proxy.listen_port,
                b"GET /ping HTTP/1.1\r\nHost: localhost\r\n\r\n",
            )
            assert status == 502
            assert headers["x-ratelimit-remaining"] == "4"
            assert json.loads(body)["error"] == "upstream_unavailable"
            assert proxy.stats.upstream_errors == 1

    asyncio.run(run())


def test_proxy_rejects_malformed_request_with_400() -> None:
    async def run() -> None:
        clock = FakeClock()
        limiter = RateLimiterRegistry(refill_rate=5.0, capacity=5, clock=clock)

        async with RateLimitingProxyServer(
            "127.0.0.1",
            _unused_local_port(),
            port=0,
            idle_ttl=0,
            limiter=limiter,
        ) as proxy:
            status, _, body = await _send_raw_http(proxy.listen_port, b"NOT_HTTP\r\n\r\n")
            assert status == 400
            assert json.loads(body)["error"] == "invalid_request_line"

    asyncio.run(run())


def test_parse_upstream_and_cli_validation() -> None:
    assert parse_upstream("127.0.0.1:9000") == ("127.0.0.1", 9000)
    assert parse_upstream("http://localhost:8081") == ("localhost", 8081)

    with pytest.raises(ValueError):
        parse_upstream("https://localhost:8443")
    with pytest.raises(ValueError):
        parse_upstream("localhost")

    assert main(["--upstream", "localhost"]) == 2
    assert main(["--upstream", "127.0.0.1:9000", "--rate", "-1"]) == 2
    assert main(["--upstream", "127.0.0.1:9000", "--max-body-bytes", "0"]) == 2


def test_proxy_rejects_oversized_body_with_413() -> None:
    async def run() -> None:
        clock = FakeClock()
        limiter = RateLimiterRegistry(refill_rate=5.0, capacity=5, clock=clock)

        async with RateLimitingProxyServer(
            "127.0.0.1",
            _unused_local_port(),
            port=0,
            idle_ttl=0,
            max_body_bytes=16,
            limiter=limiter,
        ) as proxy:
            payload = (
                b"POST /upload HTTP/1.1\r\nHost: localhost\r\nContent-Length: 1024\r\n\r\n"
            )
            status, _, body = await _send_raw_http(proxy.listen_port, payload)
            assert status == 413
            parsed = json.loads(body)
            assert parsed["error"] == "request_body_too_large"
            assert parsed["max_body_bytes"] == 16
            assert limiter.active_clients == 0

    asyncio.run(run())


def test_proxy_exempt_path_bypasses_rate_limit() -> None:
    async def run() -> None:
        async def ok_upstream(reader: asyncio.StreamReader, writer: asyncio.StreamWriter) -> None:
            await reader.readuntil(b"\r\n\r\n")
            writer.write(b"HTTP/1.1 200 OK\r\nContent-Length: 2\r\n\r\nok")
            await writer.drain()
            writer.close()
            await writer.wait_closed()

        upstream = await asyncio.start_server(ok_upstream, "127.0.0.1", 0)
        upstream_port = int(upstream.sockets[0].getsockname()[1])

        try:
            clock = FakeClock()
            limiter = RateLimiterRegistry(refill_rate=1.0, capacity=1, clock=clock)
            async with RateLimitingProxyServer(
                "127.0.0.1",
                upstream_port,
                port=0,
                idle_ttl=0,
                exempt_paths=["/health"],
                limiter=limiter,
            ) as proxy:
                health_req = b"GET /health?probe=1 HTTP/1.1\r\nHost: localhost\r\n\r\n"
                api_req = b"GET /api HTTP/1.1\r\nHost: localhost\r\n\r\n"

                s1, h1, _ = await _send_raw_http(proxy.listen_port, health_req)
                s2, _, _ = await _send_raw_http(proxy.listen_port, health_req)
                assert s1 == 200 and s2 == 200
                assert "x-ratelimit-limit" not in h1
                assert limiter.active_clients == 0

                assert (await _send_raw_http(proxy.listen_port, api_req))[0] == 200
                assert (await _send_raw_http(proxy.listen_port, api_req))[0] == 429
                assert (await _send_raw_http(proxy.listen_port, health_req))[0] == 200
        finally:
            upstream.close()
            await upstream.wait_closed()

    asyncio.run(run())
