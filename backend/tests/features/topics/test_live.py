"""Tests for reading single messages for display."""

from types import SimpleNamespace
from typing import Any
from unittest.mock import AsyncMock, patch

import pytest

from app.features.topics.live import read_image, read_message, read_positions
from app.infra.mcap import CorruptedMCAPError
from app.infra.recorder import RecorderUnavailableError

JOINT = SimpleNamespace(position=[1.0, 2.0], name=["a", "b"])
IMAGE = SimpleNamespace(format="jpeg", data=b"\xff\xd8")


def _recorder(data: bytes | None = b"mcap") -> AsyncMock:
    recorder = AsyncMock()
    recorder.next_message.return_value = data
    return recorder


@pytest.mark.parametrize(
    ("decoded", "message", "image", "positions"),
    [
        (JOINT, {"position": [1.0, 2.0], "name": ["a", "b"]}, None, {"positions": [1.0, 2.0], "names": ["a", "b"]}),
        (IMAGE, {"format": "jpeg", "data": "ffd8"}, b"\xff\xd8", None),
        (SimpleNamespace(encoding="rgb8", data=b"\x00"), {"encoding": "rgb8", "data": "00"}, None, None),
    ],
)
async def test_each_reader_picks_its_kind_of_data(decoded: Any, message: Any, image: Any, positions: Any) -> None:
    with patch("app.features.topics.live.read_live_message", return_value=SimpleNamespace(decoded=decoded)):
        assert await read_message(_recorder(), "t") == message
        assert await read_image(_recorder(), "t") == image
        assert await read_positions(_recorder(), "t") == positions


async def test_without_a_message_there_is_nothing_to_show() -> None:
    unavailable = AsyncMock()
    unavailable.next_message.side_effect = RecorderUnavailableError("gone")
    for recorder in (_recorder(None), unavailable):
        assert await read_message(recorder, "t") is None
        assert await read_image(recorder, "t") is None
        assert await read_positions(recorder, "t") is None


async def test_an_unreadable_message_is_not_shown() -> None:
    with patch("app.features.topics.live.read_live_message", side_effect=CorruptedMCAPError("bad")):
        assert await read_message(_recorder(), "t") is None
