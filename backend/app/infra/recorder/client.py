"""HTTP client of the recorder service."""

from collections.abc import AsyncIterator
from http import HTTPStatus

import httpx

from app.infra.recorder.errors import (
    AlreadyRecordingError,
    NotRecordingError,
    RecorderError,
    RecorderUnavailableError,
)
from app.infra.recorder.schemas import ActiveRecording, FinishedRecording, RecorderEvent, RecorderStatus

_TIMEOUT = httpx.Timeout(5.0)
# Starting waits for the robot's topics, and stopping for everything to be on disk.
_RECORDING_TIMEOUT = httpx.Timeout(5.0, read=300.0)
# Events arrive every 0.5 s.
_EVENTS_TIMEOUT = httpx.Timeout(5.0, read=10.0)

_EVENT_PREFIX = "data:"


class RecorderClient:
    def __init__(self, url: str, transport: httpx.AsyncBaseTransport | None = None) -> None:
        # The recorder is on the same machine, so proxy settings must not apply.
        self._http = httpx.AsyncClient(base_url=url, timeout=_TIMEOUT, transport=transport, trust_env=False)

    async def close(self) -> None:
        await self._http.aclose()

    async def get_status(self) -> RecorderStatus:
        response = await self._request("GET", "/status")
        return RecorderStatus.model_validate_json(response.content)

    async def set_subscriptions(self, topics: dict[str, str | None]) -> None:
        """Observe exactly these topics; the values name the parameter with the sensor time."""
        body = {"topics": {name: {"stamp": stamp} for name, stamp in topics.items()}}
        await self._request("PUT", "/subscriptions", json=body)

    async def start(self, recording_id: str, topics: list[str]) -> ActiveRecording:
        """Record `topics` into the directory `recording_id` of the shared output directory.

        Raises:
            AlreadyRecordingError: When a recording is already in progress.
        """
        response = await self._request(
            "POST",
            "/recordings",
            json={"id": recording_id, "topics": topics},
            timeout=_RECORDING_TIMEOUT,
            conflict=AlreadyRecordingError,
        )
        return ActiveRecording.model_validate_json(response.content)

    async def stop(self) -> FinishedRecording:
        """Stop the recording; returns once its files are closed.

        Raises:
            NotRecordingError: When no recording is in progress.
        """
        response = await self._request(
            "POST", "/recordings/stop", timeout=_RECORDING_TIMEOUT, conflict=NotRecordingError
        )
        return FinishedRecording.model_validate_json(response.content)

    async def next_message(self, topic: str) -> bytes | None:
        """The next message of an observed topic as an MCAP file, or None if none arrives soon."""
        response = await self._request("GET", "/message", params={"topic": topic}, missing_ok=True)
        return response.content if response.status_code == HTTPStatus.OK else None

    async def events(self) -> AsyncIterator[RecorderEvent]:
        """Status and observations, twice a second until the connection breaks."""
        try:
            async with self._http.stream("GET", "/events", timeout=_EVENTS_TIMEOUT) as response:
                response.raise_for_status()
                async for line in response.aiter_lines():
                    if line.startswith(_EVENT_PREFIX):
                        yield RecorderEvent.model_validate_json(line.removeprefix(_EVENT_PREFIX))
        except httpx.HTTPError as e:
            raise _unavailable(e) from e

    async def _request(
        self,
        method: str,
        path: str,
        *,
        json: object = None,
        params: dict[str, str] | None = None,
        timeout: httpx.Timeout = _TIMEOUT,
        conflict: type[RecorderError] = RecorderError,
        missing_ok: bool = False,
    ) -> httpx.Response:
        """Send a request and turn error responses into exceptions."""
        try:
            response = await self._http.request(method, path, json=json, params=params, timeout=timeout)
        except httpx.HTTPError as e:
            raise _unavailable(e) from e
        if response.is_success or (missing_ok and response.status_code == HTTPStatus.NOT_FOUND):
            return response
        try:
            detail = str(response.json()["detail"])
        except (ValueError, KeyError, TypeError):
            detail = f"HTTP {response.status_code}"
        if response.status_code == HTTPStatus.CONFLICT:
            raise conflict(detail)
        if response.status_code == HTTPStatus.SERVICE_UNAVAILABLE:
            raise RecorderUnavailableError(detail)
        raise RecorderError(detail)


def _unavailable(cause: httpx.HTTPError) -> RecorderUnavailableError:
    return RecorderUnavailableError(f"The recorder service does not answer ({type(cause).__name__})")
