"""Tests for the HTTP API."""

import asyncio
import json
from collections.abc import Iterator
from concurrent.futures import Future
from unittest.mock import MagicMock, patch

import pytest
from fastapi.testclient import TestClient

from recorder.api import EventHub, create_app
from recorder.models import (
    ActiveRecording,
    AlreadyRecordingError,
    FinishedRecording,
    NotRecordingError,
    RecorderError,
)
from recorder.monitor import TopicState

FINISHED = FinishedRecording(id="rec", started_at=1.0, ended_at=2.0, messages=None, warnings=[], error=None)


@pytest.fixture
def recorder() -> MagicMock:
    recorder = MagicMock()
    recorder.status.return_value = (None, None)
    recorder.start.return_value = ActiveRecording(id="rec", started_at=1.0)
    recorder.stop.return_value = FINISHED
    return recorder


@pytest.fixture
def monitor() -> MagicMock:
    monitor = MagicMock()
    monitor.qos_overrides.return_value = {"/arm": "reliable"}
    monitor.take_arrivals.return_value = {"/arm": [(1.5, 7)]}
    monitor.topics.return_value = [TopicState(name="/arm", type="t", qos="RELIABLE", error=None)]
    return monitor


@pytest.fixture
def client(recorder: MagicMock, monitor: MagicMock) -> Iterator[TestClient]:
    yield TestClient(create_app(recorder, monitor))


def test_status(client: TestClient, recorder: MagicMock) -> None:
    recorder.status.return_value = (ActiveRecording(id="rec2", started_at=3.0), FINISHED)
    status = client.get("/status").json()
    assert status["connected"] is True
    assert status["recording"] == {"id": "rec2", "started_at": 3.0}
    assert status["last_recording"]["id"] == "rec"


def test_subscriptions(client: TestClient, monitor: MagicMock) -> None:
    body = {"topics": {"/arm": {"stamp": "header.stamp"}, "/cam": {"stamp": None}}}
    assert client.put("/subscriptions", json=body).status_code == 204
    monitor.set_wanted.assert_called_once_with({"/arm": True, "/cam": False})


def test_start_and_stop(client: TestClient, recorder: MagicMock) -> None:
    assert client.post("/recordings", json={"id": "rec", "topics": ["/arm"]}).json()["id"] == "rec"
    recorder.start.assert_called_once_with("rec", ["/arm"], {"/arm": "reliable"})
    assert client.post("/recordings/stop").json()["ended_at"] == 2.0


@pytest.mark.parametrize("recording_id", ["", ".", "..", "a/b", "/a", "../a", "a/"])
def test_a_recording_cannot_leave_the_output_directory(client: TestClient, recording_id: str) -> None:
    response = client.post("/recordings", json={"id": recording_id, "topics": ["/arm"]})
    assert response.status_code == 422


def test_errors(client: TestClient, recorder: MagicMock) -> None:
    body = {"id": "rec", "topics": ["/arm"]}
    recorder.start.side_effect = AlreadyRecordingError("busy")
    assert client.post("/recordings", json=body).status_code == 409
    recorder.start.side_effect = RecorderError("disk full")
    response = client.post("/recordings", json=body)
    assert (response.status_code, response.json()["detail"]) == (500, "disk full")
    recorder.stop.side_effect = NotRecordingError("idle")
    assert client.post("/recordings/stop").status_code == 409


def test_message(client: TestClient, monitor: MagicMock) -> None:
    arrived: Future[bytes] = Future()
    arrived.set_result(b"mcap")
    failed: Future[bytes] = Future()
    failed.set_exception(LookupError("no definition"))
    monitor.next_message.side_effect = [arrived, failed, Future(), None]

    with patch("recorder.api.MESSAGE_TIMEOUT_SEC", 0.01):
        responses = [client.get("/message", params={"topic": "/arm"}) for _ in range(4)]

    assert [r.status_code for r in responses] == [200, 500, 204, 404]
    assert responses[0].content == b"mcap"


async def test_events_reach_every_client(recorder: MagicMock, monitor: MagicMock) -> None:
    app = create_app(recorder, monitor)
    endpoint = next(route.endpoint for route in app.routes if route.path == "/events")  # type: ignore[attr-defined]
    streams = [(await endpoint()).body_iterator for _ in range(2)]
    recorder.stop.side_effect = NotRecordingError("idle")
    with patch("recorder.api.EVENT_INTERVAL_SEC", 0.01):
        async with app.router.lifespan_context(app):
            events = await asyncio.gather(*(anext(stream) for stream in streams))
    assert events[0] == events[1]
    event = json.loads(events[0].removeprefix("data: "))
    assert event["messages"] == {"/arm": [[1.5, 7]]}
    assert event["topics"] == [{"name": "/arm", "type": "t", "qos": "RELIABLE", "error": None}]
    assert event["recording"] is None


async def test_a_slow_client_loses_the_oldest_events() -> None:
    hub = EventHub()
    stream = hub.listen()
    first = asyncio.ensure_future(anext(stream))
    await asyncio.sleep(0)
    for i in range(30):
        hub.publish(str(i))
    received = [await first] + [await anext(stream) for _ in range(19)]
    await stream.aclose()
    assert received[-1] == "data: 29\n\n"
    assert received[0] == "data: 10\n\n"
    hub.publish("nobody listens")


def test_shutdown_saves_a_recording(recorder: MagicMock, monitor: MagicMock) -> None:
    with TestClient(create_app(recorder, monitor)):
        pass
    recorder.stop.assert_called_once()
