"""JSON-safe form of decoded messages, with binary data and long lists shortened."""

import math
from array import array
from typing import Any

_MAX_BYTES_PREVIEW = 64
_MAX_LIST_PREVIEW = 20


def message_to_dict(decoded: Any) -> dict[str, Any]:
    """Convert a decoded ROS 2 or dora message to a JSON-safe dict."""
    return {name: sanitize_value(value) for name, value in _fields(decoded).items()}


def sanitize_value(value: Any) -> Any:
    """Convert a message field value to a JSON-safe form."""
    if isinstance(value, bytes):
        if len(value) <= _MAX_BYTES_PREVIEW:
            return value.hex()
        return f"<bytes: {len(value):,}B>"
    if isinstance(value, (list, tuple, array)):
        if len(value) > _MAX_LIST_PREVIEW:
            preview = [sanitize_value(v) for v in value[:_MAX_LIST_PREVIEW]]
            return {
                "__truncated": True,
                "length": len(value),
                "preview": preview,
            }
        return [sanitize_value(v) for v in value]
    if isinstance(value, dict):
        return {k: sanitize_value(v) for k, v in value.items()}
    if isinstance(value, float):
        if math.isnan(value):
            return "NaN"
        if math.isinf(value):
            return "Infinity" if value > 0 else "-Infinity"
        return value
    if value is None or isinstance(value, (bool, int, str)):
        return value
    return message_to_dict(value)


def _fields(decoded: Any) -> dict[str, Any]:
    """Field values of a message object; mcap_ros2 generates classes with `__slots__`."""
    names = getattr(type(decoded), "__slots__", None) or getattr(decoded, "__dict__", {})
    return {name: getattr(decoded, name) for name in names}
