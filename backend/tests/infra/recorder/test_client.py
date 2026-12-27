"""Tests for the client of the recorder service."""

import json
from collections.abc import Callable

import httpx
import pytest

from app.infra.recorder import (
    AlreadyRecordingError,
    NotRecordingError,
    RecorderClient,
    RecorderError,
    RecorderUnavailableError,
)

STATUS = {"connected": True, "recording": None, "last_recording": None}
FINISHED = {"id": "rec", "started_at": 1.0, "ended_at": 2.0, "messages": None, "warnings": [], "error": None}


def _client(handler: Callable[[httpx.Request], httpx.Response]) -> RecorderClient:
    return RecorderClient("http://recorder", transport=httpx.MockTransport(handler))


def _failing(status_code: int, detail: str = "reason") -> RecorderClient:
    return _client(lambda _request: httpx.Response(status_code, json={"detail": detail}))


async def test_requests() -> None:
    seen: list[tuple[str, str, object]] = []
    answers = {
        "/status": httpx.Response(200, json=STATUS),
        "/subscriptions": httpx.Response(204),
        "/recordings": httpx.Response(200, json={"id": "rec", "started_at": 1.0}),
        "/recordings/stop": httpx.Response(200, json=FINISHED),
    }

    def handle(request: httpx.Request) -> httpx.Response:
        seen.append((request.method, request.url.path, json.loads(request.content or b"null")))
        return answers[request.url.path]

    client = _client(handle)
    assert (await client.get_status()).connected
    await client.set_subscriptions({"arm/state": "stamp_ns", "cam/image": None})
    assert (await client.start("rec", ["arm/state"])).id == "rec"
    assert (await client.stop()).ended_at == 2.0
    await client.close()

    topics = {"arm/state": {"stamp": "stamp_ns"}, "cam/image": {"stamp": None}}
    assert seen == [
        ("GET", "/status", None),
        ("PUT", "/subscriptions", {"topics": topics}),
        ("POST", "/recordings", {"id": "rec", "topics": ["arm/state"]}),
        ("POST", "/recordings/stop", None),
    ]


async def test_next_message() -> None:
    client = _client(lambda request: httpx.Response(200, content=request.url.params["topic"].encode()))
    assert await client.next_message("/a b&c") == b"/a b&c"
    assert await _client(lambda _request: httpx.Response(204)).next_message("t") is None
    assert await _failing(404).next_message("t") is None


async def test_error_answers() -> None:
    with pytest.raises(AlreadyRecordingError, match="reason"):
        await _failing(409).start("rec", ["t"])
    with pytest.raises(NotRecordingError, match="reason"):
        await _failing(409).stop()
    with pytest.raises(RecorderUnavailableError, match="reason"):
        await _failing(503).start("rec", ["t"])
    with pytest.raises(RecorderError, match="disk full"):
        await _failing(500, "disk full").start("rec", ["t"])
    with pytest.raises(RecorderError, match="HTTP 502"):
        await _client(lambda _request: httpx.Response(502, text="Bad Gateway")).stop()


async def test_events() -> None:
    event = STATUS | {
        "time": 5.0,
        "topics": [{"name": "arm/state", "type": None, "qos": "", "error": None}],
        "messages": {"arm/state": [[4.5, 7], [4.6, None]]},
    }
    body = f": keep-alive\n\ndata: {json.dumps(event)}\n\ndata:{json.dumps(event)}\n\n"
    client = _client(lambda _request: httpx.Response(200, text=body))
    events = [e async for e in client.events()]
    assert len(events) == 2
    assert events[0].messages["arm/state"] == [(4.5, 7), (4.6, None)]


async def test_no_answer() -> None:
    def refuse(_request: httpx.Request) -> httpx.Response:
        raise httpx.ConnectError("refused")

    client = _client(refuse)
    with pytest.raises(RecorderUnavailableError, match="does not answer"):
        await client.get_status()
    with pytest.raises(RecorderUnavailableError, match="does not answer"):
        _ = [e async for e in client.events()]
