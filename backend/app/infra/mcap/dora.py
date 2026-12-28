"""Reading recordings made by the dora recorder (`dora-recorder/`).

These hold Arrow data instead of ROS 2 messages. Each message is shaped like the
decoded ROS 2 message that the features expect, so that they need no knowledge
of dora. The recording config's `dora.topics` section supplies what the data
does not say about itself (see docs/domain/dora.md).
"""

import heapq
import json
from collections import defaultdict
from collections.abc import Iterable, Iterator
from dataclasses import dataclass, field
from types import SimpleNamespace
from typing import Any

import numpy as np
import pyarrow as pa

from app.settings import DoraTopic

PROFILE = "dora"
METADATA_TOPIC_PREFIX = "_dora/metadata/"

# How many places a message can be moved forward to restore the send order.
# Bounds the memory use, since the waiting messages can be raw images.
_REORDER_WINDOW = 8

_COMPRESSED_ENCODINGS = frozenset({"jpeg", "jpg", "png", "webp"})


@dataclass(order=True)
class DoraRecord:
    """An undecoded dora message with the parameters its sender attached."""

    publish_time_ns: int
    sequence: int
    topic: str = field(compare=False)
    data: bytes = field(compare=False)
    parameters: dict[str, Any] = field(compare=False)


def with_metadata_topics(topics: list[str]) -> list[str]:
    """Add the channels that hold the metadata of the given topics."""
    return [name for topic in topics for name in (METADATA_TOPIC_PREFIX + topic, topic)]


def read_records(messages: Iterable[tuple[str, Any]]) -> Iterator[DoraRecord]:
    """Join (topic, mcap message) pairs with their metadata and restore the send order.

    The recorder writes the metadata right before its message, with the same
    sequence number.
    """
    metadata: dict[str, Any] = {}
    waiting: dict[str, list[DoraRecord]] = defaultdict(list)
    for topic, message in messages:
        if topic.startswith(METADATA_TOPIC_PREFIX):
            metadata[topic.removeprefix(METADATA_TOPIC_PREFIX)] = message
            continue
        described_by = metadata.get(topic)
        if described_by is not None and described_by.sequence == message.sequence:
            parameters = _parse_parameters(described_by.data)
        else:
            parameters = {}
        record = DoraRecord(
            publish_time_ns=message.publish_time,
            sequence=message.sequence,
            topic=topic,
            data=message.data,
            parameters=parameters,
        )
        heapq.heappush(waiting[topic], record)
        if len(waiting[topic]) > _REORDER_WINDOW:
            yield heapq.heappop(waiting[topic])
    yield from heapq.merge(*(sorted(records) for records in waiting.values()))


def decode_record(record: DoraRecord, mapping: DoraTopic | None) -> tuple[str, SimpleNamespace]:
    """Return the message type name and the message in its ROS 2-like shape.

    - image: `data` (bytes) with `format`, or with `encoding` / `width` / `height` if uncompressed
    - joint: `position` and `name`
    - struct: its fields
    - anything else: `data`
    """
    mapping = mapping if mapping is not None else DoraTopic()
    array = _read_array(record.data)
    image = _to_image(array, record.parameters) if _may_be_image(array, record.parameters, mapping) else None

    if image is not None:
        kind, body = "image", image
    elif pa.types.is_struct(array.type) and len(array) == 1:
        fields = {name: _to_namespace(value) for name, value in array[0].as_py().items()}
        kind, body = "joint" if "position" in fields else "value", fields
    elif mapping.kind == "joint":
        names = mapping.joint_names or [f"joint{i + 1}" for i in range(len(array))]
        kind, body = "joint", {"position": array.to_pylist(), "name": names}
    else:
        kind, body = "value", {"data": _to_value(array)}

    stamp_ns = _stamp_ns(record.parameters.get(mapping.stamp)) if mapping.stamp is not None else None
    if stamp_ns is not None:
        sec, nanosec = divmod(stamp_ns, 1_000_000_000)
        body["header"] = SimpleNamespace(stamp=SimpleNamespace(sec=sec, nanosec=nanosec))
    return f"dora/{kind}", SimpleNamespace(**body)


def _parse_parameters(metadata: bytes) -> dict[str, Any]:
    """Drop the type tags: `{"width": {"int": 640}}` becomes `{"width": 640}`."""
    parameters = json.loads(metadata)["p"]
    return {name: next(iter(tagged.values())) for name, tagged in parameters.items()}


def _read_array(data: bytes) -> Any:
    """Read the Arrow array of a message. No bytes at all mean a message without data."""
    if not data:
        return pa.nulls(0)
    with pa.ipc.open_stream(data) as stream:
        return stream.read_next_batch().column(0)


def _may_be_image(array: Any, parameters: dict[str, Any], mapping: DoraTopic) -> bool:
    if mapping.kind is not None:
        return mapping.kind == "image"
    return pa.types.is_uint8(array.type) and "encoding" in parameters


def _to_image(array: Any, parameters: dict[str, Any]) -> dict[str, Any] | None:
    """Return None when the parameters do not say how to read the pixels."""
    if not pa.types.is_integer(array.type):
        return None
    encoding = str(parameters.get("encoding", "")).lower()
    data = array.to_numpy(zero_copy_only=False).tobytes()
    if encoding in _COMPRESSED_ENCODINGS:
        return {"format": encoding, "data": data}
    if not encoding or "width" not in parameters or "height" not in parameters:
        return None
    return {"encoding": encoding, "width": parameters["width"], "height": parameters["height"], "data": data}


def _to_value(array: Any) -> Any:
    if len(array) == 1:
        return _to_namespace(array[0].as_py())
    if pa.types.is_primitive(array.type) and array.null_count == 0:
        return array.to_numpy(zero_copy_only=False)  # Much faster than a list for e.g. audio
    return _to_namespace(array.to_pylist())


def _to_namespace(value: Any) -> Any:
    """Make nested structs accessible as attributes, like nested ROS 2 messages."""
    if isinstance(value, dict):
        return SimpleNamespace(**{name: _to_namespace(item) for name, item in value.items()})
    if isinstance(value, list):
        return [_to_namespace(item) for item in value]
    return value


def _stamp_ns(value: Any) -> int | None:
    """Read a sensor time given as integer nanoseconds or as a dora datetime."""
    if isinstance(value, str):
        try:
            value = int(np.datetime64(value.removesuffix("Z"), "ns").astype(np.int64))
        except ValueError:
            return None
    return value if isinstance(value, int) and value > 0 else None
