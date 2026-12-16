"""Asyncio HTTP/1.1 reverse proxy with per-client token-bucket enforcement."""

from __future__ import annotations

import argparse
import asyncio
import json
import sys
from collections.abc import Sequence
from dataclasses import dataclass
from http import HTTPStatus
from typing import Self
from urllib.parse import urlparse

from .limiter import Decision, RateLimiterRegistry

MAX_HEADER_BYTES = 64 * 1024
DEFAULT_CHUNK_BYTES = 16 * 1024

HOP_BY_HOP_HEADERS = frozenset(
    {
        "connection",
        "keep-alive",
        "proxy-authenticate",
        "proxy-authorization",
        "te",
        "trailers",
        "transfer-encoding",
        "upgrade",
    }
)

MANAGED_RESPONSE_HEADERS = frozenset(
    {
        "connection",
        "x-ratelimit-limit",
        "x-ratelimit-remaining",
        "x-ratelimit-reset",
    }
)


@dataclass(slots=True)
class ProxyStats:
    """Runtime counters exposed for monitoring and test assertions."""

    total_requests: int = 0
    allowed_requests: int = 0
    rejected_requests: int = 0
    upstream_errors: int = 0


def parse_upstream(raw: str) -> tuple[str, int]:
    """Parse 'host:port' or 'http://host:port' into (host, port)."""
    value = raw.strip()
    if not value:
        raise ValueError("upstream address cannot be empty")

    if "://" not in value:
        value = f"http://{value}"

    parsed = urlparse(value)
    if parsed.scheme != "http":
        raise ValueError(f"unsupported upstream scheme '{parsed.scheme}'; only http is supported")
    if not parsed.hostname or parsed.port is None:
        raise ValueError("upstream must include both host and port")
    if not (1 <= parsed.port <= 65535):
        raise ValueError("upstream port must be between 1 and 65535")
    return parsed.hostname, parsed.port


def _build_json_response(
    status: HTTPStatus,
    payload: dict[str, object],
    extra_headers: dict[str, str] | None = None,
) -> bytes:
    body = json.dumps(payload, separators=(",", ":")).encode("utf-8")
    lines = [
        f"HTTP/1.1 {status.value} {status.phrase}",
        "Content-Type: application/json",
        f"Content-Length: {len(body)}",
        "Connection: close",
    ]
    if extra_headers:
        for name, value in extra_headers.items():
            lines.append(f"{name}: {value}")
    head = "\r\n".join(lines).encode("latin-1") + b"\r\n\r\n"
    return head + body


def _parse_headers(raw_lines: list[bytes]) -> list[tuple[str, str]]:
    headers: list[tuple[str, str]] = []
    for raw_line in raw_lines:
        decoded = raw_line.decode("latin-1")
        if ":" not in decoded:
            raise ValueError(f"malformed header line: {decoded!r}")
        name, value = decoded.split(":", 1)
        clean_name = name.strip()
        if not clean_name:
            raise ValueError("empty header name")
        headers.append((clean_name, value.strip()))
    return headers


def _extract_content_length(headers: list[tuple[str, str]]) -> int:
    seen: int | None = None
    for name, value in headers:
        if name.lower() != "content-length":
            continue
        try:
            length = int(value)
        except ValueError as exc:
            raise ValueError(f"invalid Content-Length: {value!r}") from exc
        if length < 0:
            raise ValueError("Content-Length cannot be negative")
        if seen is not None and seen != length:
            raise ValueError("conflicting Content-Length headers")
        seen = length
    return seen or 0


def _resolve_client_key(
    peername: object,
    headers: list[tuple[str, str]],
    trust_forwarded_for: bool,
) -> str:
    if trust_forwarded_for:
        for name, value in headers:
            if name.lower() == "x-forwarded-for" and value:
                first_hop = value.split(",", 1)[0].strip()
                if first_hop:
                    return first_hop
    if isinstance(peername, tuple) and peername:
        return str(peername[0])
    return "unknown"


DEFAULT_MAX_BODY_BYTES = 1024 * 1024


def _rewrite_response_head(raw_head: bytes, decision: Decision | None) -> bytes:
    """Inject rate-limit headers into upstream response head before forwarding."""
    header_text = raw_head.decode("latin-1")
    lines = header_text.split("\r\n")
    status_line = lines[0]
    kept_headers = [
        line
        for line in lines[1:]
        if line and line.split(":", 1)[0].strip().lower() not in MANAGED_RESPONSE_HEADERS
    ]
    if decision is not None:
        for key, val in decision.headers().items():
            kept_headers.append(f"{key}: {val}")
    kept_headers.append("Connection: close")
    return ("\r\n".join([status_line, *kept_headers]) + "\r\n\r\n").encode("latin-1")


class RateLimitingProxyServer:
    """Asyncio TCP server applying token-bucket rate limits before proxying HTTP/1.1."""

    def __init__(
        self,
        upstream_host: str,
        upstream_port: int,
        *,
        host: str = "127.0.0.1",
        port: int = 8080,
        refill_rate: float = 10.0,
        burst_capacity: int = 20,
        trust_forwarded_for: bool = False,
        idle_ttl: float = 300.0,
        upstream_timeout: float = 10.0,
        max_body_bytes: int = DEFAULT_MAX_BODY_BYTES,
        exempt_paths: Sequence[str] = (),
        limiter: RateLimiterRegistry | None = None,
    ) -> None:
        if max_body_bytes <= 0:
            raise ValueError("max_body_bytes must be a positive integer")
        self.upstream_host = upstream_host
        self.upstream_port = upstream_port
        self.host = host
        self.port = port
        self.trust_forwarded_for = trust_forwarded_for
        self.idle_ttl = idle_ttl
        self.upstream_timeout = upstream_timeout
        self.max_body_bytes = int(max_body_bytes)
        self.exempt_paths = frozenset(p.strip() for p in exempt_paths if p.strip())
        self.limiter = limiter or RateLimiterRegistry(refill_rate, burst_capacity)
        self.stats = ProxyStats()
        self._server: asyncio.Server | None = None
        self._prune_task: asyncio.Task[None] | None = None

    @property
    def listen_port(self) -> int:
        if self._server is None or not self._server.sockets:
            return self.port
        return int(self._server.sockets[0].getsockname()[1])

    async def __aenter__(self) -> Self:
        await self.start()
        return self

    async def __aexit__(self, *_: object) -> None:
        await self.close()

    async def start(self) -> None:
        if self._server is not None:
            return
        self._server = await asyncio.start_server(
            self._handle_client,
            self.host,
            self.port,
            limit=MAX_HEADER_BYTES,
        )
        if self.idle_ttl > 0:
            self._prune_task = asyncio.create_task(self._prune_loop())

    async def close(self) -> None:
        if self._prune_task is not None:
            self._prune_task.cancel()
            try:
                await self._prune_task
            except asyncio.CancelledError:
                pass
            self._prune_task = None
        if self._server is not None:
            self._server.close()
            await self._server.wait_closed()
            self._server = None

    async def serve_forever(self) -> None:
        await self.start()
        assert self._server is not None
        async with self._server:
            await self._server.serve_forever()

    async def _prune_loop(self) -> None:
        interval = max(1.0, min(self.idle_ttl / 2.0, 60.0))
        while True:
            await asyncio.sleep(interval)
            self.limiter.prune_idle(self.idle_ttl)

    async def _handle_client(
        self,
        reader: asyncio.StreamReader,
        writer: asyncio.StreamWriter,
    ) -> None:
        peername = writer.get_extra_info("peername")
        try:
            try:
                raw_head = await asyncio.wait_for(
                    reader.readuntil(b"\r\n\r\n"),
                    timeout=self.upstream_timeout,
                )
            except (asyncio.IncompleteReadError, TimeoutError):
                return
            except asyncio.LimitOverrunError:
                await self._send_and_drain(
                    writer,
                    _build_json_response(
                        HTTPStatus.REQUEST_HEADER_FIELDS_TOO_LARGE,
                        {"error": "request_headers_too_large"},
                    ),
                )
                return

            lines = raw_head[:-4].split(b"\r\n")
            if not lines:
                return

            request_line = lines[0].decode("latin-1")
            parts = request_line.split(" ")
            if len(parts) != 3 or not parts[2].startswith("HTTP/1."):
                await self._send_and_drain(
                    writer,
                    _build_json_response(
                        HTTPStatus.BAD_REQUEST,
                        {"error": "invalid_request_line"},
                    ),
                )
                return

            method, target, version = parts
            try:
                headers = _parse_headers(lines[1:])
                content_length = _extract_content_length(headers)
            except ValueError as exc:
                await self._send_and_drain(
                    writer,
                    _build_json_response(
                        HTTPStatus.BAD_REQUEST,
                        {"error": "malformed_headers", "detail": str(exc)},
                    ),
                )
                return

            if any(
                name.lower() == "transfer-encoding" and "chunked" in val.lower()
                for name, val in headers
            ):
                await self._send_and_drain(
                    writer,
                    _build_json_response(
                        HTTPStatus.NOT_IMPLEMENTED,
                        {"error": "chunked_request_body_not_supported"},
                    ),
                )
                return

            if content_length > self.max_body_bytes:
                await self._send_and_drain(
                    writer,
                    _build_json_response(
                        HTTPStatus.REQUEST_ENTITY_TOO_LARGE,
                        {
                            "error": "request_body_too_large",
                            "max_body_bytes": self.max_body_bytes,
                        },
                    ),
                )
                return

            body = b""
            if content_length > 0:
                try:
                    body = await asyncio.wait_for(
                        reader.readexactly(content_length),
                        timeout=self.upstream_timeout,
                    )
                except (asyncio.IncompleteReadError, TimeoutError):
                    await self._send_and_drain(
                        writer,
                        _build_json_response(
                            HTTPStatus.BAD_REQUEST,
                            {"error": "incomplete_request_body"},
                        ),
                    )
                    return

            self.stats.total_requests += 1
            client_key = _resolve_client_key(peername, headers, self.trust_forwarded_for)
            target_path = target.split("?", 1)[0]
            decision: Decision | None = None

            if target_path not in self.exempt_paths:
                decision = self.limiter.check(client_key)
                if not decision.allowed:
                    self.stats.rejected_requests += 1
                    await self._send_and_drain(
                        writer,
                        _build_json_response(
                            HTTPStatus.TOO_MANY_REQUESTS,
                            {
                                "error": "rate_limit_exceeded",
                                "client": client_key,
                                "retry_after": round(decision.retry_after, 3),
                            },
                            extra_headers=decision.headers(),
                        ),
                    )
                    return

            self.stats.allowed_requests += 1
            await self._forward_upstream(
                writer=writer,
                method=method,
                target=target,
                version=version,
                headers=headers,
                body=body,
                client_key=client_key,
                decision=decision,
            )
        finally:
            writer.close()
            try:
                await writer.wait_closed()
            except OSError:
                pass

    async def _forward_upstream(
        self,
        *,
        writer: asyncio.StreamWriter,
        method: str,
        target: str,
        version: str,
        headers: list[tuple[str, str]],
        body: bytes,
        client_key: str,
        decision: Decision | None,
    ) -> None:
        upstream_reader: asyncio.StreamReader | None = None
        upstream_writer: asyncio.StreamWriter | None = None
        try:
            upstream_reader, upstream_writer = await asyncio.wait_for(
                asyncio.open_connection(self.upstream_host, self.upstream_port),
                timeout=self.upstream_timeout,
            )

            outbound_lines = [f"{method} {target} {version}"]
            forwarded_for_seen = False
            for name, value in headers:
                lower = name.lower()
                if lower in HOP_BY_HOP_HEADERS:
                    continue
                if lower == "x-forwarded-for":
                    outbound_lines.append(f"X-Forwarded-For: {value}, {client_key}")
                    forwarded_for_seen = True
                else:
                    outbound_lines.append(f"{name}: {value}")
            if not forwarded_for_seen:
                outbound_lines.append(f"X-Forwarded-For: {client_key}")
            outbound_lines.append("Connection: close")

            request_head = ("\r\n".join(outbound_lines) + "\r\n\r\n").encode("latin-1")
            upstream_writer.write(request_head)
            if body:
                upstream_writer.write(body)
            await upstream_writer.drain()

            raw_response_head = await asyncio.wait_for(
                upstream_reader.readuntil(b"\r\n\r\n"),
                timeout=self.upstream_timeout,
            )
            rewritten_head = _rewrite_response_head(raw_response_head[:-4], decision)
            writer.write(rewritten_head)

            while True:
                chunk = await asyncio.wait_for(
                    upstream_reader.read(DEFAULT_CHUNK_BYTES),
                    timeout=self.upstream_timeout,
                )
                if not chunk:
                    break
                writer.write(chunk)
            await writer.drain()
        except (OSError, asyncio.IncompleteReadError, asyncio.LimitOverrunError, TimeoutError):
            self.stats.upstream_errors += 1
            await self._send_and_drain(
                writer,
                _build_json_response(
                    HTTPStatus.BAD_GATEWAY,
                    {"error": "upstream_unavailable"},
                    extra_headers=decision.headers() if decision is not None else None,
                ),
            )
        finally:
            if upstream_writer is not None:
                upstream_writer.close()
                try:
                    await upstream_writer.wait_closed()
                except OSError:
                    pass

    @staticmethod
    async def _send_and_drain(writer: asyncio.StreamWriter, data: bytes) -> None:
        writer.write(data)
        await writer.drain()


def build_parser() -> argparse.ArgumentParser:
    """Create the command-line parser for token-bucket-proxy."""
    parser = argparse.ArgumentParser(
        prog="token-bucket-proxy",
        description="Run an HTTP/1.1 reverse proxy with per-client token-bucket rate limiting.",
    )
    parser.add_argument(
        "--upstream",
        required=True,
        help="Target backend in host:port or http://host:port form.",
    )
    parser.add_argument(
        "--host",
        default="127.0.0.1",
        help="Bind interface address (default: 127.0.0.1).",
    )
    parser.add_argument(
        "--port",
        type=int,
        default=8080,
        help="Listening port (default: 8080).",
    )
    parser.add_argument(
        "--rate",
        type=float,
        default=10.0,
        help="Token refill rate in requests per second (default: 10.0).",
    )
    parser.add_argument(
        "--burst",
        type=int,
        default=20,
        help="Maximum token burst capacity per client (default: 20).",
    )
    parser.add_argument(
        "--trust-forwarded-for",
        action="store_true",
        help="Key buckets by the leftmost X-Forwarded-For IP instead of the peer address.",
    )
    parser.add_argument(
        "--idle-ttl",
        type=float,
        default=300.0,
        help="Seconds before inactive client buckets are pruned (default: 300.0).",
    )
    parser.add_argument(
        "--timeout",
        type=float,
        default=10.0,
        help="Upstream and socket read timeout in seconds (default: 10.0).",
    )
    parser.add_argument(
        "--max-body-bytes",
        type=int,
        default=DEFAULT_MAX_BODY_BYTES,
        help="Maximum Content-Length request body size in bytes (default: 1048576).",
    )
    parser.add_argument(
        "--exempt-path",
        action="append",
        default=[],
        help="Request path exempt from rate-limiting (repeatable, e.g. /health).",
    )
    return parser


def main(argv: Sequence[str] | None = None) -> int:
    """CLI entry point returning process exit code."""
    parser = build_parser()
    args = parser.parse_args(argv)

    try:
        upstream_host, upstream_port = parse_upstream(args.upstream)
        server = RateLimitingProxyServer(
            upstream_host,
            upstream_port,
            host=args.host,
            port=args.port,
            refill_rate=args.rate,
            burst_capacity=args.burst,
            trust_forwarded_for=args.trust_forwarded_for,
            idle_ttl=args.idle_ttl,
            upstream_timeout=args.timeout,
            max_body_bytes=args.max_body_bytes,
            exempt_paths=args.exempt_path,
        )
    except ValueError as exc:
        print(f"error: {exc}", file=sys.stderr)
        return 2

    try:
        asyncio.run(server.serve_forever())
    except KeyboardInterrupt:
        return 0
    return 0
