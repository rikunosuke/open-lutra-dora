"""HTTP API of the recorder. See docs/domain/recorder_api.md for the contract."""

from __future__ import annotations

import asyncio
import json
import time
from collections.abc import AsyncGenerator, AsyncIterator
from contextlib import asynccontextmanager, suppress
from dataclasses import asdict
from pathlib import PurePath
from typing import TYPE_CHECKING, Any

from fastapi import FastAPI, HTTPException, Request, Response, status
from fastapi.responses import JSONResponse, StreamingResponse
from pydantic import BaseModel, Field, field_validator

from recorder.models import AlreadyRecordingError, NotRecordingError, RecorderError

if TYPE_CHECKING:
    from recorder.bag_recorder import BagRecorder
    from recorder.monitor import Monitor

EVENT_INTERVAL_SEC = 0.5
# A topic slower than this looks silent to `GET /message`.
MESSAGE_TIMEOUT_SEC = 1.0
# Events held for a client that does not read them; older ones are dropped.
_CLIENT_QUEUE = 20


class SubscribedTopic(BaseModel):
    # Any value requests `header.stamp`; the name only matters to other recorders.
    stamp: str | None = None


class SubscriptionsRequest(BaseModel):
    topics: dict[str, SubscribedTopic]


class StartRequest(BaseModel):
    id: str
    topics: list[str] = Field(min_length=1)

    @field_validator("id")
    @classmethod
    def _is_a_directory_name(cls, value: str) -> str:
        if value in ("", ".", "..") or PurePath(value).name != value:
            raise ValueError("must be a plain directory name")
        return value


class EventHub:
    """Sends every event to every connected client."""

    def __init__(self) -> None:
        self._clients: set[asyncio.Queue[str]] = set()

    def publish(self, event: str) -> None:
        for queue in self._clients:
            if queue.full():
                queue.get_nowait()
            queue.put_nowait(event)

    async def listen(self) -> AsyncGenerator[str, None]:
        queue: asyncio.Queue[str] = asyncio.Queue(_CLIENT_QUEUE)
        self._clients.add(queue)
        try:
            while True:
                yield f"data: {await queue.get()}\n\n"
        finally:
            self._clients.discard(queue)


def create_app(recorder: BagRecorder, monitor: Monitor) -> FastAPI:
    hub = EventHub()

    def current_status() -> dict[str, Any]:
        active, last = recorder.status()
        return {
            "connected": True,
            "recording": asdict(active) if active else None,
            "last_recording": asdict(last) if last else None,
        }

    async def publish_events() -> None:
        while True:
            event = current_status() | {
                "messages": monitor.take_arrivals(),
                "topics": [asdict(topic) for topic in monitor.topics()],
                # After the arrivals, so that none of them is newer.
                "time": time.monotonic(),
            }
            hub.publish(json.dumps(event, separators=(",", ":")))
            await asyncio.sleep(EVENT_INTERVAL_SEC)

    @asynccontextmanager
    async def lifespan(_app: FastAPI) -> AsyncIterator[None]:
        publisher = asyncio.create_task(publish_events())
        yield
        publisher.cancel()
        with suppress(NotRecordingError):
            await asyncio.to_thread(recorder.stop)

    app = FastAPI(title="OpenLUTRA ROS 2 recorder", lifespan=lifespan)

    @app.exception_handler(RecorderError)
    async def _recorder_error(_request: Request, exc: RecorderError) -> JSONResponse:
        conflict = isinstance(exc, (AlreadyRecordingError, NotRecordingError))
        code = status.HTTP_409_CONFLICT if conflict else status.HTTP_500_INTERNAL_SERVER_ERROR
        return JSONResponse(status_code=code, content={"detail": str(exc)})

    @app.get("/status")
    async def get_status() -> dict[str, Any]:
        return current_status()

    @app.put("/subscriptions", status_code=status.HTTP_204_NO_CONTENT)
    def set_subscriptions(request: SubscriptionsRequest) -> None:
        monitor.set_wanted({name: topic.stamp is not None for name, topic in request.topics.items()})

    # `def`, not `async def`: starting and stopping block for seconds.
    @app.post("/recordings")
    def start_recording(request: StartRequest) -> dict[str, Any]:
        return asdict(recorder.start(request.id, request.topics, monitor.qos_overrides()))

    @app.post("/recordings/stop")
    def stop_recording() -> dict[str, Any]:
        return asdict(recorder.stop())

    @app.get("/message")
    async def next_message(topic: str) -> Response:
        future = monitor.next_message(topic)
        if future is None:
            raise HTTPException(status.HTTP_404_NOT_FOUND, f"{topic} is not subscribed")
        try:
            data = await asyncio.wait_for(asyncio.wrap_future(future), MESSAGE_TIMEOUT_SEC)
        except (asyncio.TimeoutError, asyncio.CancelledError):
            return Response(status_code=status.HTTP_204_NO_CONTENT)
        except Exception as e:
            raise HTTPException(status.HTTP_500_INTERNAL_SERVER_ERROR, f"{topic}: {e}") from e
        return Response(data, media_type="application/octet-stream")

    @app.get("/events")
    async def events() -> StreamingResponse:
        return StreamingResponse(hub.listen(), media_type="text/event-stream", headers={"Cache-Control": "no-cache"})

    return app
