from __future__ import annotations

import asyncio
import base64
import contextlib
import ctypes
import ctypes.util
import ipaddress
import json
import logging
import secrets
import shutil
import socket
import subprocess
import sys
from typing import Any

import aiohttp
from aiohttp import web

from .bridge import Bridge, Image
from .config import Config, is_loopback

logger = logging.getLogger("dusha_acp_worker.server")

TAILSCALE_V4 = ipaddress.IPv4Network("100.64.0.0/10")
TAILSCALE_V6 = ipaddress.IPv6Network("fd7a:115c:a1e0::/48")
PING_SECONDS = 15.0


class _Sockaddr(ctypes.Structure):
    _fields_ = [("sa_family", ctypes.c_ushort), ("sa_data", ctypes.c_char * 14)]


class _SockaddrIn(ctypes.Structure):
    _fields_ = [
        ("sin_family", ctypes.c_ushort),
        ("sin_port", ctypes.c_uint16),
        ("sin_addr", ctypes.c_uint8 * 4),
        ("sin_zero", ctypes.c_char * 8),
    ]


class _SockaddrIn6(ctypes.Structure):
    _fields_ = [
        ("sin6_family", ctypes.c_ushort),
        ("sin6_port", ctypes.c_uint16),
        ("sin6_flowinfo", ctypes.c_uint32),
        ("sin6_addr", ctypes.c_uint8 * 16),
        ("sin6_scope_id", ctypes.c_uint32),
    ]


class _Ifaddrs(ctypes.Structure):
    pass


_Ifaddrs._fields_ = [
    ("ifa_next", ctypes.POINTER(_Ifaddrs)),
    ("ifa_name", ctypes.c_char_p),
    ("ifa_flags", ctypes.c_uint),
    ("ifa_addr", ctypes.POINTER(_Sockaddr)),
]


def _is_tailscale_ip(ip: ipaddress.IPv4Address | ipaddress.IPv6Address) -> bool:
    if ip.is_loopback or ip.is_link_local:
        return False
    if isinstance(ip, ipaddress.IPv4Address):
        return ip in TAILSCALE_V4
    return ip in TAILSCALE_V6


def _interface_tailscale_ips() -> list[str]:
    if sys.platform != "linux":
        return []
    libc_name = ctypes.util.find_library("c")
    if not libc_name:
        return []
    libc = ctypes.CDLL(libc_name)
    ptr = ctypes.POINTER(_Ifaddrs)()
    if libc.getifaddrs(ctypes.byref(ptr)) != 0:
        return []
    found: list[str] = []
    try:
        current = ptr
        while current:
            addr = current.contents.ifa_addr
            if addr:
                family = addr.contents.sa_family
                ip: ipaddress.IPv4Address | ipaddress.IPv6Address | None = None
                if family == socket.AF_INET:
                    raw = bytes(ctypes.cast(addr, ctypes.POINTER(_SockaddrIn)).contents.sin_addr)
                    ip = ipaddress.IPv4Address(raw)
                elif family == socket.AF_INET6:
                    raw = bytes(ctypes.cast(addr, ctypes.POINTER(_SockaddrIn6)).contents.sin6_addr)
                    ip = ipaddress.IPv6Address(raw)
                if ip is not None and _is_tailscale_ip(ip):
                    found.append(str(ip))
            current = current.contents.ifa_next
    finally:
        libc.freeifaddrs(ptr)
    return list(dict.fromkeys(found))


def tailscale_ips() -> list[str]:
    binary = shutil.which("tailscale")
    if binary:
        try:
            result = subprocess.run([binary, "ip"], capture_output=True, text=True, timeout=2, check=False)
            if result.returncode == 0:
                ips = []
                for line in result.stdout.splitlines():
                    text = line.strip()
                    with contextlib.suppress(ValueError):
                        ips.append(str(ipaddress.ip_address(text)))
                if ips:
                    return list(dict.fromkeys(ips))
        except (OSError, subprocess.SubprocessError):
            pass
    return _interface_tailscale_ips()


def resolve_hosts(hosts: list[str]) -> list[str]:
    resolved: list[str] = []
    for entry in hosts:
        if entry == "tailscale":
            ips = tailscale_ips()
            if not ips:
                logger.warning("no tailscale IP found on this host")
            resolved.extend(ips)
        else:
            resolved.append(entry)
    unique = list(dict.fromkeys(resolved))
    if not unique:
        logger.warning("no server bind hosts resolved, falling back to 127.0.0.1")
        return ["127.0.0.1"]
    return unique


def _authorized(request: web.Request, expected: str) -> bool:
    if not expected:
        return True
    supplied = request.headers.get("X-Companion-Token", "")
    if not supplied:
        auth = request.headers.get("Authorization", "")
        if auth.lower().startswith("bearer "):
            supplied = auth[7:].strip()
    return bool(supplied) and secrets.compare_digest(supplied.encode("utf-8"), expected.encode("utf-8"))


def _optional_int(raw: str | None, name: str) -> int | None:
    if raw is None or raw == "":
        return None
    try:
        return int(raw)
    except ValueError as error:
        raise web.HTTPUnprocessableEntity(
            text=json.dumps({"detail": f"invalid integer for {name}"}), content_type="application/json"
        ) from error


def _parse_images(raw: Any) -> list[Image]:
    if not raw:
        return []
    if not isinstance(raw, list):
        raise ValueError("'images' must be a list")
    images: list[Image] = []
    for item in raw:
        if not isinstance(item, dict):
            raise ValueError("each image must be an object")
        mime_type = str(item.get("mime_type") or item.get("mimeType") or "")
        encoded = str(item.get("data") or "")
        if not mime_type or not encoded:
            raise ValueError("each image needs mime_type and base64 data")
        images.append(Image(mime_type, base64.b64decode(encoded)))
    return images


async def _dispatch_send(
    payload: Any, bridge: Bridge, path_channel_id: int | None = None
) -> dict[str, Any]:
    if not isinstance(payload, dict):
        raise ValueError("request body must be a JSON object")
    raw_channel = path_channel_id if path_channel_id is not None else payload.get("channel_id")
    if raw_channel is None:
        channel_id = bridge.default_channel_id()
        if channel_id is None:
            raise ValueError("channel_id is required")
    elif isinstance(raw_channel, bool) or not isinstance(raw_channel, int):
        raise ValueError("channel_id must be an integer")
    else:
        channel_id = raw_channel
    text = str(payload.get("text") or "")
    source = str(payload.get("source") or "client").strip() or "client"
    images = _parse_images(payload.get("images"))
    if not text.strip() and not images:
        raise ValueError("text or images required")
    reply = await bridge.handle(channel_id, text, images or None, source=source)
    result: dict[str, Any] = {"ok": True, "channel_id": channel_id}
    if reply is not None:
        result["reply"] = reply
    return result


def _format_url(host: str, port: int) -> str:
    if ":" in host and not host.startswith("["):
        return f"http://[{host}]:{port}"
    return f"http://{host}:{port}"


class WorkerServer:
    """Multi-client HTTP, SSE, and WebSocket server bound to local and Tailscale addresses."""

    def __init__(self, config: Config, bridge: Bridge):
        self.config = config
        self.bridge = bridge
        self.runner: web.AppRunner | None = None
        self.bound: list[tuple[str, int]] = []
        self.urls: list[str] = []

    def _app(self) -> web.Application:
        token = self.config.dusha.resolved_token()

        @web.middleware
        async def auth_middleware(request: web.Request, handler: Any) -> web.StreamResponse:
            if request.path != "/health" and not _authorized(request, token):
                return web.json_response({"detail": "unauthorized"}, status=401)
            return await handler(request)

        app = web.Application(middlewares=[auth_middleware])
        app.router.add_get("/health", self._health)
        app.router.add_get("/channels", self._channels)
        app.router.add_get("/events", self._events)
        app.router.add_post("/send", self._send)
        app.router.add_post("/channels/{channel_id}/send", self._send)
        app.router.add_get("/ws", self._ws)
        return app

    async def start(self) -> None:
        hosts = resolve_hosts(self.config.server.hosts)
        if not self.config.dusha.resolved_token() and any(not is_loopback(host) for host in hosts):
            raise ValueError("refusing to bind non-loopback address without a dusha token")
        self.runner = web.AppRunner(self._app(), access_log=None)
        await self.runner.setup()
        self.bound = []
        self.urls = []
        for host in hosts:
            site = web.TCPSite(self.runner, host, self.config.server.port)
            await site.start()
            sockets = site._server.sockets if site._server is not None else []
            port = sockets[0].getsockname()[1] if sockets else self.config.server.port
            self.bound.append((host, port))
            self.urls.append(_format_url(host, port))
        logger.info("worker server listening on %s", ", ".join(self.urls))

    async def close(self) -> None:
        if self.runner is not None:
            await self.runner.cleanup()
            self.runner = None
            self.bound = []
            self.urls = []

    async def _health(self, _: web.Request) -> web.Response:
        return web.json_response({"ok": True})

    async def _channels(self, _: web.Request) -> web.Response:
        return web.json_response({"channels": self.bridge.channels_info()})

    async def _send(self, request: web.Request) -> web.Response:
        path_id = _optional_int(request.match_info.get("channel_id"), "channel_id")
        try:
            payload = await request.json()
            result = await _dispatch_send(payload, self.bridge, path_id)
        except (ValueError, json.JSONDecodeError) as error:
            return web.json_response({"detail": str(error)}, status=422)
        return web.json_response(result)

    async def _events(self, request: web.Request) -> web.StreamResponse:
        channel_id = _optional_int(request.query.get("channel_id"), "channel_id")
        history = max(0, _optional_int(request.query.get("history"), "history") or 0)
        response = web.StreamResponse(
            status=200,
            headers={"Content-Type": "text/event-stream", "Cache-Control": "no-cache"},
        )
        await response.prepare(request)
        backlog, queue = self.bridge.attach(channel_id=channel_id, history=history)
        try:
            for item in backlog:
                await response.write(f"data: {json.dumps(item)}\n\n".encode())
            while True:
                try:
                    item = await asyncio.wait_for(queue.get(), timeout=PING_SECONDS)
                except TimeoutError:
                    await response.write(b": ping\n\n")
                    continue
                if channel_id is None or item["channel_id"] == channel_id:
                    await response.write(f"data: {json.dumps(item)}\n\n".encode())
        except (ConnectionResetError, aiohttp.ClientConnectionResetError, asyncio.CancelledError):
            pass
        finally:
            self.bridge.detach(queue)
        return response

    async def _ws(self, request: web.Request) -> web.WebSocketResponse:
        channel_id = _optional_int(request.query.get("channel_id"), "channel_id")
        history = max(0, _optional_int(request.query.get("history"), "history") or 0)
        ws = web.WebSocketResponse(heartbeat=PING_SECONDS)
        await ws.prepare(request)
        backlog, queue = self.bridge.attach(channel_id=channel_id, history=history)

        async def pump() -> None:
            for item in backlog:
                await ws.send_json(item)
            while True:
                item = await queue.get()
                if channel_id is None or item["channel_id"] == channel_id:
                    await ws.send_json(item)

        writer = asyncio.create_task(pump())
        try:
            async for message in ws:
                if message.type == aiohttp.WSMsgType.TEXT:
                    try:
                        payload = json.loads(message.data)
                        result = await _dispatch_send(payload, self.bridge, channel_id)
                        await ws.send_json({"event": "ack", **result})
                    except (ValueError, json.JSONDecodeError) as error:
                        await ws.send_json({"event": "error", "message": str(error)})
                elif message.type == aiohttp.WSMsgType.ERROR:
                    break
        except asyncio.CancelledError:
            pass
        finally:
            writer.cancel()
            with contextlib.suppress(asyncio.CancelledError, Exception):
                await writer
            self.bridge.detach(queue)
        return ws
