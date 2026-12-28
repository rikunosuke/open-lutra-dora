"""Tests for message definitions."""

from recorder.definition import full_definition

DEFINITIONS = {
    "vendor_msgs/msg/Arm": "\n".join(
        [
            "# Comment",
            "uint8 MODE_IDLE=0",
            "std_msgs/Header header",
            "Joint[<=8] joints  # same package",
            "vendor_msgs/msg/Joint tool",
            "float64[3] offset",
            "string<=10 label",
        ]
    ),
    "vendor_msgs/msg/Joint": "float64 position",
    "std_msgs/msg/Header": "builtin_interfaces/Time stamp\nstring frame_id",
    "builtin_interfaces/msg/Time": "int32 sec\nuint32 nanosec",
}


def test_every_used_type_follows_once() -> None:
    text = full_definition("vendor_msgs/msg/Arm", DEFINITIONS.__getitem__)
    sections = text.split("=" * 80 + "\n")
    assert sections[0].startswith("# Comment")
    assert [s.splitlines()[0] for s in sections[1:]] == [
        "MSG: std_msgs/Header",
        "MSG: vendor_msgs/Joint",
        "MSG: builtin_interfaces/Time",
    ]
