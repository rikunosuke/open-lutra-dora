"""Full text of ROS 2 message definitions, as stored in MCAP schemas."""

import re
from collections.abc import Callable

_SEPARATOR = "=" * 80
_PRIMITIVES = frozenset(
    ["bool", "byte", "char", "float32", "float64", "int8", "uint8", "int16", "uint16", "int32", "uint32", "int64", "uint64", "string", "wstring"]
)


def full_definition(msg_type: str, read_definition: Callable[[str], str]) -> str:
    """Definition of `msg_type` followed by those of every type it uses.

    Args:
        msg_type: e.g. "sensor_msgs/msg/JointState".
        read_definition: Returns the `.msg` text of such a type.
    """
    text = read_definition(msg_type)
    sections = [text]
    seen = {msg_type}
    pending = _used_types(msg_type, text)
    while pending:
        used = pending.pop(0)
        if used in seen:
            continue
        seen.add(used)
        text = read_definition(used)
        package, _, name = used.split("/")
        sections.append(f"{_SEPARATOR}\nMSG: {package}/{name}\n{text}")
        pending.extend(_used_types(used, text))
    return "\n".join(sections)


def _used_types(msg_type: str, text: str) -> list[str]:
    """Message types of the fields declared in a `.msg` text."""
    used = []
    for line in text.splitlines():
        match = re.match(r"\s*([A-Za-z][\w/]*)", line)
        if match is None or match[1] in _PRIMITIVES:
            continue
        package, _, name = match[1].rpartition("/")
        used.append(f"{package.removesuffix('/msg') or msg_type.split('/')[0]}/msg/{name}")
    return used
