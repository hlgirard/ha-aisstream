"""Websocket client for the Open Waters AIS v1 stream (no Home Assistant imports)."""

from __future__ import annotations

import asyncio
import json
import logging
import random
import time
from collections.abc import Callable
from typing import Any

import aiohttp

from .const import (
    AUTH_FAIL_THRESHOLD,
    BACKOFF_INITIAL,
    BACKOFF_MAX,
    CONFIRM_TIMEOUT,
    CONNECT_TIMEOUT,
    HEARTBEAT,
    IDLE_TIMEOUT,
    STABLE_CONNECTION,
    SUBSCRIBED_TYPES,
    USER_AGENT,
    WS_URL,
)

_LOGGER = logging.getLogger(__name__)

_CLOSED = (aiohttp.WSMsgType.CLOSE, aiohttp.WSMsgType.CLOSING, aiohttp.WSMsgType.CLOSED)


class AisStreamError(Exception):
    """Base error."""


class CannotConnect(AisStreamError):
    """The websocket could not be established."""


class InvalidSubscription(AisStreamError):
    """The server refused the token or the subscription.

    The v1 stream closes the connection (code 1008) when the token is bad,
    and answers a subscription the tier does not allow with an error frame.
    """


def build_subscription(boxes: list[list[list[float]]]) -> dict[str, Any]:
    """Build a v1 subscribe frame. Boxes are [[lat1, lon1], [lat2, lon2]]."""
    flat = [
        [min(lat1, lat2), min(lon1, lon2), max(lat1, lat2), max(lon1, lon2)]
        for (lat1, lon1), (lat2, lon2) in boxes
    ]
    return {"type": "subscribe", "bbox": flat}


def _stream_url(token: str) -> str:
    return f"{WS_URL}?key={token}" if token else WS_URL


def _decode(msg: aiohttp.WSMessage) -> dict[str, Any] | None:
    data = msg.data
    if isinstance(data, bytes):
        data = data.decode("utf-8", errors="replace")
    try:
        parsed = json.loads(data)
    except ValueError:
        _LOGGER.debug("Ignoring non-JSON frame: %.200s", data)
        return None
    return parsed if isinstance(parsed, dict) else None


def _to_envelope(ev: dict[str, Any]) -> dict[str, Any] | None:
    """Translate a v1 event into the aisstream envelope the models expect.

    The v1 `message` payload uses the same go-ais field names as the old
    aisstream.io stream, so only the envelope differs.
    """
    mtype = ev.get("msg_type")
    message = ev.get("message")
    if not isinstance(mtype, str) or not isinstance(message, dict):
        return None
    return {
        "MessageType": mtype,
        "Message": {mtype: message},
        "MetaData": {
            "MMSI": ev.get("mmsi") or message.get("UserID"),
            "time_utc": ev.get("time"),
            "Source": ev.get("source"),
            "Attribution": ev.get("attribution"),
            "Synthesized": bool(ev.get("synthesized")),
        },
    }


async def _connect(
    session: aiohttp.ClientSession, token: str, heartbeat: float | None = HEARTBEAT
) -> aiohttp.ClientWebSocketResponse:
    try:
        async with asyncio.timeout(CONNECT_TIMEOUT):
            return await session.ws_connect(
                _stream_url(token),
                compress=15,
                heartbeat=heartbeat,
                max_msg_size=0,
                headers={"User-Agent": USER_AGENT},
            )
    except (TimeoutError, aiohttp.ClientError, OSError) as err:
        raise CannotConnect(f"{type(err).__name__}: {err}") from err


async def _await_welcome(
    ws: aiohttp.ClientWebSocketResponse, token_supplied: bool
) -> dict[str, Any]:
    """Wait for the welcome frame; returns it."""
    try:
        async with asyncio.timeout(CONFIRM_TIMEOUT):
            while True:
                msg = await ws.receive()
                if msg.type in _CLOSED or msg.type == aiohttp.WSMsgType.ERROR:
                    raise InvalidSubscription(f"connection closed before welcome ({ws.close_code})")
                if msg.type not in (aiohttp.WSMsgType.TEXT, aiohttp.WSMsgType.BINARY):
                    continue
                parsed = _decode(msg)
                if parsed is None:
                    continue
                ftype = parsed.get("type")
                if ftype == "error":
                    raise InvalidSubscription(str(parsed.get("error")))
                if ftype == "welcome":
                    if token_supplied and parsed.get("role") == "anonymous":
                        raise InvalidSubscription("token was not accepted")
                    return parsed
                # Events before the welcome are unexpected; tolerate them.
    except TimeoutError as err:
        raise CannotConnect("no welcome frame received") from err


async def validate_subscription(
    session: aiohttp.ClientSession, subscription: dict[str, Any], token: str = ""
) -> None:
    """Open a connection, subscribe and wait for the welcome frame."""
    # Short-lived: no heartbeat (aiohttp can leave its timer scheduled after close).
    ws = await _connect(session, token, heartbeat=None)
    try:
        await ws.send_str(json.dumps(subscription))
        await _await_welcome(ws, token_supplied=bool(token))
    finally:
        await ws.close()


class AisStreamClient:
    """Keeps a subscription alive and hands decoded messages to a callback."""

    def __init__(
        self,
        session: aiohttp.ClientSession,
        subscription_factory: Callable[[], dict[str, Any]],
        on_message: Callable[[dict[str, Any], float], None],
        on_status: Callable[[bool], None] | None = None,
        name: str = "aisstream",
        on_auth_failed: Callable[[], None] | None = None,
        token: str = "",
    ) -> None:
        """Initialise. subscription_factory is re-evaluated on every connect."""
        self._session = session
        self._subscription_factory = subscription_factory
        self._on_message = on_message
        self._on_status = on_status
        self._token = token
        self.name = name
        self.connected = False
        self.last_message: float | None = None
        self.last_error: str | None = None
        self.connect_count = 0
        self.message_count = 0
        self.compression: bool | None = None  # not reported by the v1 stream
        self._backoff = BACKOFF_INITIAL
        self._on_auth_failed = on_auth_failed
        self.rejections = 0  # consecutive subscriptions refused

    def _set_connected(self, value: bool, log: bool = True) -> None:
        if value != self.connected:
            self.connected = value
            if log and value and self.connect_count > 1:
                _LOGGER.info("%s: connection to Open Waters AIS restored", self.name)
            elif log and not value:
                _LOGGER.info(
                    "%s: connection to Open Waters AIS lost (%s), reconnecting",
                    self.name,
                    self.last_error or "closed by server",
                )
            if self._on_status:
                self._on_status(value)

    async def run(self) -> None:
        """Run forever, reconnecting with exponential backoff and jitter."""
        while True:
            started = time.monotonic()
            try:
                if await self._run_once():
                    # Idle stream: reconnect straight away, keep "connected" on.
                    continue
            except asyncio.CancelledError:
                self._set_connected(False, log=False)  # shutting down
                raise
            except InvalidSubscription as err:
                self.last_error = str(err)
                self.rejections += 1
                _LOGGER.debug("%s: subscription rejected: %s", self.name, err)
                if self.rejections == AUTH_FAIL_THRESHOLD:
                    _LOGGER.warning(
                        "%s: Open Waters AIS rejected the subscription %d times in a row."
                        " Check the token",
                        self.name,
                        self.rejections,
                    )
                    if self._on_auth_failed:
                        self._on_auth_failed()
            except CannotConnect as err:
                self.last_error = str(err)
                _LOGGER.debug("%s: cannot connect: %s", self.name, err)
            except Exception as err:
                self.last_error = f"{type(err).__name__}: {err}"
                _LOGGER.exception("%s: unexpected error", self.name)
            self._set_connected(False)
            if time.monotonic() - started > STABLE_CONNECTION:
                self._backoff = BACKOFF_INITIAL
            delay = self._backoff * random.uniform(0.75, 1.25)
            self._backoff = min(self._backoff * 2, BACKOFF_MAX)
            _LOGGER.debug("%s: reconnecting in %.1fs", self.name, delay)
            await asyncio.sleep(delay)

    async def _run_once(self) -> bool:
        """Connect and stream. Returns True if the stream went idle."""
        ws = await _connect(self._session, self._token)
        try:
            await ws.send_str(json.dumps(self._subscription_factory()))
            welcome = await _await_welcome(ws, token_supplied=bool(self._token))
            self.connect_count += 1
            self.rejections = 0
            self.last_error = None
            self._set_connected(True)
            _LOGGER.debug("subscribed (role=%s)", welcome.get("role"))
            while True:
                try:
                    async with asyncio.timeout(IDLE_TIMEOUT):
                        msg = await ws.receive()
                except TimeoutError:
                    _LOGGER.debug("%s: idle for %ss, reconnecting", self.name, IDLE_TIMEOUT)
                    return True
                if msg.type in _CLOSED:
                    _LOGGER.debug("%s: closed by server (code=%s)", self.name, ws.close_code)
                    return False
                if msg.type == aiohttp.WSMsgType.ERROR:
                    raise CannotConnect(f"websocket error: {ws.exception()}")
                if msg.type not in (aiohttp.WSMsgType.TEXT, aiohttp.WSMsgType.BINARY):
                    continue
                parsed = _decode(msg)
                if parsed is None:
                    continue
                ftype = parsed.get("type")
                if ftype == "error":
                    raise InvalidSubscription(str(parsed.get("error")))
                if ftype != "event" or parsed.get("msg_type") not in SUBSCRIBED_TYPES:
                    continue
                envelope = _to_envelope(parsed)
                if envelope is None:
                    continue
                now = time.time()
                self.last_message = now
                self.message_count += 1
                try:
                    self._on_message(envelope, now)
                except Exception:
                    # One bad message must not cost the connection.
                    _LOGGER.exception("%s: failed to handle message: %.500s", self.name, msg.data)
        finally:
            await ws.close()
