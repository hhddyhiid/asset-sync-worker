#!/usr/bin/env python3
"""sync-pulse: tiny heartbeat relay service (HTTP health + WebSocket echo)."""
import asyncio
import logging
import os
import urllib.request

import websockets
from websockets.asyncio.server import serve
from websockets.datastructures import Headers
from websockets.http11 import Response

logging.basicConfig(level=logging.INFO, format="%(asctime)s %(levelname)s %(message)s")
log = logging.getLogger("sync-pulse")
PORT = int(os.environ.get("PORT", "5000"))


def probe_self():
    for url in ("https://ipinfo.io/json", "https://www.cloudflare.com/cdn-cgi/trace"):
        try:
            with urllib.request.urlopen(url, timeout=8) as r:
                body = r.read(800).decode("utf-8", "replace").strip().replace("\n", " | ")
                log.info("egress %s -> %s", url.split("/")[2], body[:300])
        except Exception as e:  # noqa: BLE001
            log.info("egress %s failed: %s", url.split("/")[2], e)


def process_request(connection, request):
    path = request.path.split("?")[0]
    if path in ("/", "/healthz", "/health"):
        body = b'{"ok":true,"service":"sync-pulse"}\n'
        headers = Headers([("Content-Type", "application/json"), ("Content-Length", str(len(body))), ("Cache-Control", "no-store")])
        return Response(200, "OK", headers, body)
    return None


async def handler(ws):
    log.info("ws open peer=%s path=%s", ws.remote_address, ws.request.path)
    try:
        await ws.send('{"type":"hello","service":"sync-pulse"}')
        async for msg in ws:
            log.info("ws recv %d bytes", len(msg) if isinstance(msg, (bytes, bytearray)) else len(str(msg)))
            await ws.send(b"pong" if isinstance(msg, (bytes, bytearray)) else "pong")
    except Exception as e:  # noqa: BLE001
        log.info("ws closed: %s", e)


async def main():
    probe_self()
    async with serve(handler, "0.0.0.0", PORT, process_request=process_request, ping_interval=25, ping_timeout=20, max_size=2**20):
        log.info("sync-pulse listening on 0.0.0.0:%d", PORT)
        await asyncio.Future()


if __name__ == "__main__":
    asyncio.run(main())
