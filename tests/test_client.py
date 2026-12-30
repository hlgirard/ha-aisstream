"""Tests for the websocket client against a fake Open Waters v1 server."""

from __future__ import annotations

import asyncio
import json
from typing import Any
from unittest.mock import patch

import pytest
from aiohttp import WSMsgType, web
from aiohttp.test_utils import TestServer

from custom_components.aisstream import client as client_mod
from custom_components.aisstream.client import (
    AisStreamClient,
    CannotConnect,
    InvalidSubscription,
    build_subscription,
    validate_subscription,
)

from .conftest import API_KEY, BOSTON_BOX


def _event(mmsi: int, msg_type: str = "PositionReport") -> dict[str, Any]:
    return {
        "type": "event",
        "msg_type": msg_type,
        "mmsi": mmsi,
        "time": "2026-12-30T19:24:29.123456789Z",
        "source": "station:test",
        "attribution": "Open Waters AIS (https://openwaters.io/ais/)",
        "synthesized": False,
        "message": {"UserID": mmsi, "Latitude": 42.3, "Longitude": -71.0, "Valid": True},
    }


def _server(mode: str, received: list[dict[str, Any]]) -> web.Application:
    async def handler(request: web.Request) -> web.WebSocketResponse:
        ws = web.WebSocketResponse()
        await ws.prepare(request)
        msg = await ws.receive()
        assert msg.type in (WSMsgType.TEXT, WSMsgType.BINARY)
        received.append({"key": request.query.get("key", ""), "sub": json.loads(msg.data)})
        if mode == "silent":
            async for _ in ws:  # never send a welcome
                pass
            return ws
        token = received[-1]["key"]
        if mode == "reject" or (token and token != API_KEY):
            await ws.close(code=1008)
            return ws
        role = "anonymous" if mode == "anon" or not token else "personal"
        await ws.send_json({"type": "welcome", "role": role, "limits": {}})
        if mode == "mixed":
            await ws.send_json(_event(100))
            await ws.send_json(_event(200, "AidsToNavigationReport"))
        else:
            for i in range(3):
                await ws.send_json(_event(100 + i))
        if mode == "drop":
            await ws.close()
            return ws
        # Stay open until the client disconnects (no stray task after the test).
        async for _ in ws:
            pass
        return ws

    app = web.Application()
    app.router.add_get("/v1/stream", handler)
    return app


async def _start(mode: str, received: list) -> TestServer:
    server = TestServer(_server(mode, received))
    await server.start_server()
    return server


def _url(server: TestServer) -> str:
    return str(server.make_url("/v1/stream")).replace("http", "ws")


def test_build_subscription() -> None:
    sub = build_subscription([BOSTON_BOX])
    assert sub == {"type": "subscribe", "bbox": [[42.25, -71.10, 42.42, -70.85]]}


@pytest.mark.usefixtures("socket_enabled")
async def test_validate_ok_and_rejected() -> None:
    import aiohttp

    received: list = []
    server = await _start("ok", received)
    async with aiohttp.ClientSession() as session:
        with patch.object(client_mod, "WS_URL", _url(server)):
            await validate_subscription(session, build_subscription([BOSTON_BOX]), token=API_KEY)
            # Anonymous access needs no token.
            await validate_subscription(session, build_subscription([BOSTON_BOX]))
            with pytest.raises(InvalidSubscription):
                await validate_subscription(session, build_subscription([BOSTON_BOX]), token="bad")
    assert received[0]["key"] == API_KEY
    assert received[0]["sub"]["type"] == "subscribe"
    assert received[1]["key"] == ""
    await server.close()


@pytest.mark.usefixtures("socket_enabled")
async def test_validate_token_not_accepted() -> None:
    """A welcome with role 'anonymous' after sending a token means it was ignored."""
    import aiohttp

    received: list = []
    server = await _start("anon", received)
    async with aiohttp.ClientSession() as session:
        with patch.object(client_mod, "WS_URL", _url(server)):
            with pytest.raises(InvalidSubscription):
                await validate_subscription(session, build_subscription([BOSTON_BOX]), token=API_KEY)
            # The same server accepts an anonymous subscription.
            await validate_subscription(session, build_subscription([BOSTON_BOX]))
    await server.close()


@pytest.mark.usefixtures("socket_enabled")
async def test_client_reconnects_and_delivers() -> None:
    import aiohttp

    received: list = []
    server = await _start("drop", received)
    messages: list[int] = []
    statuses: list[bool] = []
    async with aiohttp.ClientSession() as session:
        with (
            patch.object(client_mod, "WS_URL", _url(server)),
            patch.object(client_mod, "BACKOFF_INITIAL", 0.01),
        ):
            c = AisStreamClient(
                session,
                lambda: build_subscription([BOSTON_BOX]),
                lambda m, ts: messages.append(m["MetaData"]["MMSI"]),
                statuses.append,
                token=API_KEY,
            )
            c._backoff = 0.01
            task = asyncio.create_task(c.run())
            for _ in range(200):
                if len(received) >= 2 and len(messages) >= 6:
                    break
                await asyncio.sleep(0.02)
            task.cancel()
            with pytest.raises(asyncio.CancelledError):
                await task
    assert len(received) >= 2  # reconnected after the server dropped us
    assert messages[:3] == [100, 101, 102]
    assert True in statuses and False in statuses
    assert c.compression is None  # the v1 stream does not report compression
    await server.close()


@pytest.mark.usefixtures("socket_enabled")
async def test_idle_reconnect_keeps_connected() -> None:
    """A quiet region reconnects silently instead of flapping 'connected'."""
    import aiohttp

    received: list = []
    server = await _start("hold", received)
    statuses: list[bool] = []
    async with aiohttp.ClientSession() as session:
        with (
            patch.object(client_mod, "WS_URL", _url(server)),
            patch.object(client_mod, "IDLE_TIMEOUT", 0.2),
        ):
            c = AisStreamClient(
                session,
                lambda: build_subscription([BOSTON_BOX]),
                lambda m, ts: None,
                statuses.append,
            )
            task = asyncio.create_task(c.run())
            for _ in range(200):
                if len(received) >= 2:
                    break
                await asyncio.sleep(0.02)
            task.cancel()
            with pytest.raises(asyncio.CancelledError):
                await task
    assert len(received) >= 2  # reconnected after going idle
    assert statuses[:1] == [True] and False not in statuses[:-1]
    await server.close()


@pytest.mark.usefixtures("socket_enabled")
async def test_bad_message_keeps_connection() -> None:
    """An exception while handling one message is logged, not a reconnect."""
    import aiohttp

    received: list = []
    server = await _start("hold", received)
    handled: list[int] = []

    def on_message(m: dict[str, Any], ts: float) -> None:
        mmsi = m["MetaData"]["MMSI"]
        if mmsi == 100:
            raise TypeError("bad message")
        handled.append(mmsi)

    async with aiohttp.ClientSession() as session:
        with patch.object(client_mod, "WS_URL", _url(server)):
            c = AisStreamClient(
                session, lambda: build_subscription([BOSTON_BOX]), on_message, None
            )
            task = asyncio.create_task(c.run())
            for _ in range(200):
                if len(handled) >= 2:
                    break
                await asyncio.sleep(0.02)
            task.cancel()
            with pytest.raises(asyncio.CancelledError):
                await task
    assert handled == [101, 102]
    assert len(received) == 1 and c.connect_count == 1
    await server.close()


@pytest.mark.usefixtures("socket_enabled")
async def test_unsubscribed_types_are_filtered() -> None:
    """Events outside SUBSCRIBED_TYPES never reach the message callback."""
    import aiohttp

    received: list = []
    server = await _start("mixed", received)
    handled: list[dict[str, Any]] = []

    def on_message(m: dict[str, Any], ts: float) -> None:
        handled.append(m)

    async with aiohttp.ClientSession() as session:
        with patch.object(client_mod, "WS_URL", _url(server)):
            c = AisStreamClient(
                session, lambda: build_subscription([BOSTON_BOX]), on_message, None
            )
            task = asyncio.create_task(c.run())
            for _ in range(200):
                if handled:
                    break
                await asyncio.sleep(0.02)
            await asyncio.sleep(0.05)
            task.cancel()
            with pytest.raises(asyncio.CancelledError):
                await task
    assert len(handled) == 1
    env = handled[0]
    assert env["MessageType"] == "PositionReport"
    assert env["MetaData"]["MMSI"] == 100
    assert env["MetaData"]["Source"] == "station:test"
    assert env["MetaData"]["Attribution"] == "Open Waters AIS (https://openwaters.io/ais/)"
    assert env["MetaData"]["Synthesized"] is False
    await server.close()


@pytest.mark.usefixtures("socket_enabled")
async def test_repeated_rejection_requests_reauth() -> None:
    import aiohttp

    received: list = []
    server = await _start("reject", received)
    failed: list[bool] = []
    async with aiohttp.ClientSession() as session:
        with (
            patch.object(client_mod, "WS_URL", _url(server)),
            patch.object(client_mod, "BACKOFF_MAX", 0.01),
        ):
            c = AisStreamClient(
                session, lambda: build_subscription([BOSTON_BOX]),
                lambda m, ts: None, None, on_auth_failed=lambda: failed.append(True),
            )
            c._backoff = 0.01
            task = asyncio.create_task(c.run())
            for _ in range(300):
                if len(received) >= 7:
                    break
                await asyncio.sleep(0.02)
            task.cancel()
            with pytest.raises(asyncio.CancelledError):
                await task
    assert failed == [True]  # once, at the threshold, while it keeps retrying
    await server.close()


@pytest.mark.usefixtures("socket_enabled")
async def test_welcome_timeout_is_not_a_rejection() -> None:
    """A slow server must not look like a bad token."""
    import aiohttp

    received: list = []
    server = await _start("silent", received)
    failed: list[bool] = []
    async with aiohttp.ClientSession() as session:
        with (
            patch.object(client_mod, "WS_URL", _url(server)),
            patch.object(client_mod, "CONFIRM_TIMEOUT", 0.05),
            patch.object(client_mod, "BACKOFF_MAX", 0.01),
        ):
            with pytest.raises(CannotConnect):
                await validate_subscription(session, build_subscription([BOSTON_BOX]), token=API_KEY)
            c = AisStreamClient(
                session, lambda: build_subscription([BOSTON_BOX]),
                lambda m, ts: None, None, on_auth_failed=lambda: failed.append(True),
            )
            c._backoff = 0.01
            task = asyncio.create_task(c.run())
            for _ in range(300):
                if len(received) >= 8:
                    break
                await asyncio.sleep(0.02)
            task.cancel()
            with pytest.raises(asyncio.CancelledError):
                await task
    assert len(received) >= 8
    assert failed == [] and c.rejections == 0
    assert c.last_error == "no welcome frame received"
    await server.close()
