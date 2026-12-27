"""Reads single messages from the robot for display."""

import logging
from typing import Any

from app.infra.mcap import (
    CorruptedMCAPError,
    extract_joint_names,
    extract_joint_positions,
    is_image_message,
    message_to_dict,
    read_live_message,
)
from app.infra.recorder import RecorderClient, RecorderError

logger = logging.getLogger(__name__)


async def read_message(recorder: RecorderClient, topic: str) -> dict[str, Any] | None:
    """The topic's next message in a JSON-safe form, or None if none arrives soon."""
    decoded = await _next_decoded(recorder, topic)
    return None if decoded is None else message_to_dict(decoded)


async def read_image(recorder: RecorderClient, topic: str) -> bytes | None:
    """The topic's next compressed image. None as well for other data, e.g. raw pixels."""
    decoded = await _next_decoded(recorder, topic)
    return bytes(decoded.data) if is_image_message(decoded) else None


async def read_positions(recorder: RecorderClient, topic: str) -> dict[str, Any] | None:
    """The topic's next joint positions and their names. None as well for other data."""
    decoded = await _next_decoded(recorder, topic)
    positions = extract_joint_positions(decoded)
    return {"positions": positions, "names": extract_joint_names(decoded)} if positions else None


async def _next_decoded(recorder: RecorderClient, topic: str) -> Any:
    try:
        data = await recorder.next_message(topic)
        return None if data is None else read_live_message(data).decoded
    except (RecorderError, CorruptedMCAPError) as e:
        # A display that is updated continuously just stays as it is.
        logger.debug("No live message of %s: %s", topic, e)
        return None
