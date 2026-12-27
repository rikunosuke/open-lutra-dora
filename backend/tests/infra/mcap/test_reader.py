"""Tests for the MCAP reader's user-facing error translation."""

from io import BytesIO
from pathlib import Path

import pytest
from mcap.exceptions import McapError
from mcap_ros2.writer import Writer

from app.infra.mcap import CorruptedMCAPError, MCAPReader, read_live_message


class TestCorruptedMCAPError:
    """Tests for CorruptedMCAPError.from_cause()."""

    def test_names_file_cause_and_typical_reasons(self) -> None:
        cause = McapError("unknown (opcode 173) record has length 999 that exceeds limit")
        err = CorruptedMCAPError.from_cause(Path("/data/output/rec/rec_0.mcap"), cause)
        message = str(err)
        assert "rec_0.mcap" in message
        assert "exceeds limit" in message
        assert "truncated or corrupted" in message
        assert "recording was cut short" in message
        assert "disk filled up" in message

    def test_falls_back_to_class_name_for_empty_cause(self) -> None:
        err = CorruptedMCAPError.from_cause(Path("rec_0.mcap"), McapError())
        assert "McapError" in str(err)


class TestROS2Recording:
    def test_messages_are_decoded_with_their_ros2_types(self, tmp_path: Path) -> None:
        path = tmp_path / "ros2.mcap"
        with path.open("wb") as f:
            writer = Writer(f)
            schema = writer.register_msgdef("std_msgs/msg/Float64", "float64 data")
            writer.write_message("/gripper", schema, {"data": 0.5}, log_time=100, publish_time=90)
            writer.finish()

        with MCAPReader(path) as reader:
            messages = list(reader.iter_messages(topics=["/gripper"]))

        assert [(m.topic, m.msg_type, m.timestamp_ns) for m in messages] == [("/gripper", "std_msgs/msg/Float64", 100)]
        assert messages[0].decoded.data == 0.5


class TestReadLiveMessage:
    """Tests for the single messages that the recorder hands out."""

    def test_message(self) -> None:
        buffer = BytesIO()
        writer = Writer(buffer)
        schema = writer.register_msgdef("std_msgs/msg/Float64", "float64 data")
        writer.write_message("/gripper", schema, {"data": 0.5}, log_time=1)
        writer.finish()

        message = read_live_message(buffer.getvalue())

        assert (message.topic, message.msg_type, message.decoded.data) == ("/gripper", "std_msgs/msg/Float64", 0.5)

    def test_without_a_message(self) -> None:
        buffer = BytesIO()
        Writer(buffer).finish()
        with pytest.raises(CorruptedMCAPError):
            read_live_message(buffer.getvalue())
