"""Bounded asynchronous facade for the independent VMI Unix socket.

The live backend never imports the VMI worker, image parser, provider or store.
No direct fallback is allowed, even if the isolated service is down.
"""
from __future__ import annotations

import asyncio
from contextlib import asynccontextmanager
import re

import httpx
from fastapi import APIRouter, HTTPException, Request, Response

from app.core.config import settings

VMI_SOCKET = "/run/algo-vmi/api.sock"
MAX_UPLOAD_BODY = 3 * 5 * 1024 * 1024 + 64 * 1024
MAX_RESPONSE = 8 * 1024 * 1024
router = APIRouter(prefix="/api/v1/vmi", tags=["Visual Market Intelligence"])
_inflight = {"GET": 0, "POST": 0}
_limits = {"GET": 4, "POST": 1}
_GET = re.compile(r"^(status|analyses|compare|analyses/[A-Za-z0-9]{1,64}|charts/image/[A-Za-z0-9]{1,64})$")
_POST = {"charts/generate", "manual/upload"}


@asynccontextmanager
async def _slot(method):
    # No await between check and admission: event-loop-local, no wait queue.
    if _inflight[method] >= _limits[method]:
        raise HTTPException(503, "VMI request capacity reached")
    _inflight[method] += 1
    try:
        yield
    finally:
        _inflight[method] -= 1


@router.api_route("/{path:path}", methods=["GET", "POST"])
async def proxy_vmi(path: str, request: Request):
    method = request.method
    if (method == "GET" and not _GET.fullmatch(path)) or (method == "POST" and path not in _POST):
        raise HTTPException(404, "Unknown VMI endpoint")
    if not settings.VMI_ENABLED:
        raise HTTPException(503, "VMI is disabled")
    headers = {name: request.headers[name] for name in ("authorization", "content-type")
               if name in request.headers}
    if method == "POST" and "content-length" in request.headers:
        try:
            length = int(request.headers["content-length"])
        except ValueError:
            raise HTTPException(400, "Invalid Content-Length")
        if not 0 <= length <= MAX_UPLOAD_BODY:
            raise HTTPException(413, "VMI upload body too large")

    async def bounded_body():
        size = 0
        async for chunk in request.stream():
            size += len(chunk)
            if size > MAX_UPLOAD_BODY:
                raise HTTPException(413, "VMI upload body too large")
            yield chunk

    async with _slot(method):
        try:
            async with asyncio.timeout(90 if method == "POST" else 3):
                transport = httpx.AsyncHTTPTransport(
                    uds=VMI_SOCKET, retries=0, verify=False, trust_env=False
                )  # local plain HTTP over a private Unix socket, never external TLS
                async with httpx.AsyncClient(transport=transport, timeout=httpx.Timeout(
                    85 if method == "POST" else 2, connect=0.5
                ), trust_env=False) as client:
                    async with client.stream(method, f"http://vmi/api/v1/vmi/{path}",
                                             params=request.query_params.multi_items(),
                                             headers=headers,
                                             content=bounded_body() if method == "POST" else None) as upstream:
                        data = bytearray()
                        async for chunk in upstream.aiter_bytes():
                            if len(data) + len(chunk) > MAX_RESPONSE:
                                raise HTTPException(502, "VMI response exceeded limit")
                            data.extend(chunk)
                        reply_headers = {name: upstream.headers[name] for name in
                                         ("content-type", "cache-control", "retry-after")
                                         if name in upstream.headers}
                        return Response(bytes(data), upstream.status_code, headers=reply_headers)
        except (TimeoutError, httpx.TimeoutException):
            raise HTTPException(504, "Isolated VMI service timed out")
        except httpx.HTTPError:
            raise HTTPException(503, "Isolated VMI service unavailable")
