"""Tests for reading dora recordings (Arrow IPC in MCAP)."""

import json
from pathlib import Path
from typing import Any

import numpy as np
import pyarrow as pa
import pytest
from mcap.writer import Writer

from app.features.lerobot_export.extract import decode_ros_image, extract_field_data
from app.infra.mcap import (
    CorruptedMCAPError,
    MCAPMessage,
    MCAPReader,
    extract_joint_names,
    extract_joint_positions,
    is_image_message,
    resolve_timestamp_ns,
)
from app.infra.mcap.dora import DoraRecord, decode_record
from app.settings import DoraTopic

STAMP_NS = 1_700_000_000_123_456_789


def _ipc(array: pa.Array) -> bytes:
    batch = pa.record_batch([array], names=["data"])
    sink = pa.BufferOutputStream()
    with pa.ipc.new_stream(sink, batch.schema) as writer:
        writer.write_batch(batch)
    return sink.getvalue().to_pybytes()


def _decode(array: pa.Array, parameters: dict[str, Any] | None = None, mapping: DoraTopic | None = None) -> Any:
    record = DoraRecord(publish_time_ns=1, sequence=1, topic="n/o", data=_ipc(array), parameters=parameters or {})
    return decode_record(record, mapping)


def _uint8(data: bytes) -> pa.Array:
    return pa.array(np.frombuffer(data, dtype=np.uint8))


class TestImage:
    @pytest.mark.parametrize("mapping", [None, DoraTopic(kind="image")])
    def test_compressed(self, mapping: DoraTopic | None) -> None:
        msg_type, decoded = _decode(_uint8(b"\xff\xd8jpeg"), {"encoding": "JPEG"}, mapping)
        assert msg_type == "dora/image"
        assert is_image_message(decoded)
        assert decoded.data == b"\xff\xd8jpeg"

    def test_raw_is_readable_by_the_lerobot_export(self) -> None:
        parameters = {"encoding": "bgr8", "width": 2, "height": 1}
        _, decoded = _decode(_uint8(bytes([1, 2, 3, 4, 5, 6])), parameters)
        assert decode_ros_image(decoded).tolist() == [[[3, 2, 1], [6, 5, 4]]]

    def test_16_bit_pixels_keep_their_bytes(self) -> None:
        parameters = {"encoding": "mono16", "width": 2, "height": 1}
        _, decoded = _decode(pa.array([256, 512], pa.uint16()), parameters, DoraTopic(kind="image"))
        assert decode_ros_image(decoded)[0, :, 0].tolist() == [1, 2]

    @pytest.mark.parametrize("parameters", [{}, {"encoding": "bgr8"}])
    def test_without_the_needed_parameters_it_is_a_value(self, parameters: dict[str, Any]) -> None:
        assert _decode(_uint8(b"abc"), parameters, DoraTopic(kind="image"))[0] == "dora/value"

    def test_non_integer_data_is_a_value(self) -> None:
        assert _decode(pa.array([1.5]), {"encoding": "jpeg"}, DoraTopic(kind="image"))[0] == "dora/value"

    def test_detection_can_be_overridden(self) -> None:
        assert _decode(_uint8(b"ab"), {"encoding": "jpeg"}, DoraTopic(kind="value"))[0] == "dora/value"


class TestJoint:
    def test_struct_with_position_is_detected(self) -> None:
        msg_type, decoded = _decode(pa.array([{"name": ["a", "b"], "position": [1.0, 2.0]}]))
        assert msg_type == "dora/joint"
        assert extract_joint_positions(decoded) == [1.0, 2.0]
        assert extract_joint_names(decoded) == ["a", "b"]

    def test_plain_array_needs_the_mapping(self) -> None:
        array = pa.array([1.0, 2.0], pa.float32())
        assert extract_joint_positions(_decode(array)[1]) == []
        msg_type, decoded = _decode(array, mapping=DoraTopic(kind="joint"))
        assert msg_type == "dora/joint"
        assert extract_joint_positions(decoded) == [1.0, 2.0]
        assert extract_joint_names(decoded) == ["joint1", "joint2"]

    def test_names_can_be_given(self) -> None:
        mapping = DoraTopic(kind="joint", joint_names=["shoulder", "elbow"])
        assert extract_joint_names(_decode(pa.array([1.0, 2.0]), mapping=mapping)[1]) == ["shoulder", "elbow"]


class TestValue:
    def test_scalar(self) -> None:
        _, decoded = _decode(pa.array([0.5]))
        assert extract_field_data(decoded, "data", "number").tolist() == [0.5]

    @pytest.mark.parametrize("array", [pa.array([1.0, 2.0, 3.0]), pa.array([[1.0, 2.0, 3.0]])])
    def test_list(self, array: pa.Array) -> None:
        _, decoded = _decode(array)
        assert extract_field_data(decoded, "data", "list", indices=[0, 2]).tolist() == [1.0, 3.0]

    def test_struct_fields_can_be_nested(self) -> None:
        _, decoded = _decode(pa.array([{"pose": {"position": {"x": 1.0, "y": 2.0}}}]))
        assert extract_field_data(decoded, "pose.position", "struct", keys=["x", "y"]).tolist() == [1.0, 2.0]

    def test_several_structs_and_strings(self) -> None:
        _, boxes = _decode(pa.array([{"label": "cup"}, {"label": "box"}]))
        assert [box.label for box in boxes.data] == ["cup", "box"]
        assert _decode(pa.array(["a", "b"]))[1].data == ["a", "b"]

    def test_message_without_data(self) -> None:
        record = DoraRecord(publish_time_ns=1, sequence=1, topic="n/o", data=b"", parameters={})
        msg_type, decoded = decode_record(record, None)
        assert msg_type == "dora/value"
        assert len(decoded.data) == 0


class TestStamp:
    @pytest.mark.parametrize("value", [STAMP_NS, "2023-11-14T22:13:20.123456789Z"])
    def test_mapped_parameter_is_the_sensor_time(self, value: object) -> None:
        _, decoded = _decode(pa.array([1.0]), {"t": value}, DoraTopic(stamp="t"))
        assert resolve_timestamp_ns(decoded, 42) == STAMP_NS

    @pytest.mark.parametrize("parameters", [{}, {"t": 0}, {"t": 1.5}, {"t": "soon"}])
    def test_unusable_parameter_falls_back(self, parameters: dict[str, Any]) -> None:
        _, decoded = _decode(pa.array([1.0]), parameters, DoraTopic(stamp="t"))
        assert resolve_timestamp_ns(decoded, 42) == 42

    def test_parameter_is_ignored_without_a_mapping(self) -> None:
        assert resolve_timestamp_ns(_decode(pa.array([1.0]), {"t": STAMP_NS})[1], 42) == 42


def _write_recording(path: Path, messages: list[tuple[str, int, bytes]], *, metadata: bool = True) -> None:
    """Write (topic, publish time, data) like the recorder does, one log tick apart."""
    with path.open("wb") as f:
        writer = Writer(f)
        writer.start(profile="dora")
        channels: dict[str, int] = {}
        sequences: dict[str, int] = {}
        for i, (topic, publish_time, data) in enumerate(messages):
            meta_topic = f"_dora/metadata/{topic}"
            if topic not in channels:
                channels[topic] = writer.register_channel(topic, "arrow-ipc", 0)
                channels[meta_topic] = writer.register_channel(meta_topic, "json", 0)
            sequences[topic] = sequences.get(topic, 0) + 1
            times = {"log_time": 1000 + i, "publish_time": publish_time, "sequence": sequences[topic]}
            if metadata:
                parameters = {"stamp_ns": {"int": publish_time - 5}}
                body = json.dumps({"v": 0, "hlc": [0, "x"], "p": parameters}).encode()
                writer.add_message(channels[meta_topic], data=body, **times)
            writer.add_message(channels[topic], data=data, **times)
        writer.finish()


class TestReader:
    @pytest.fixture(autouse=True)
    def _config(self, tmp_path: Path, monkeypatch: pytest.MonkeyPatch) -> None:
        config = tmp_path / "dora.yaml"
        config.write_text("dora: { topics: { arm/state: { kind: joint, stamp: stamp_ns } } }")
        monkeypatch.setenv("RECORDING_CONFIG", str(config))

    def _read(self, path: Path, **kwargs: Any) -> list[MCAPMessage]:
        with MCAPReader(path) as reader:
            return list(reader.iter_messages(**kwargs))

    def test_messages_are_joined_with_their_metadata_and_mapping(self, tmp_path: Path) -> None:
        path = tmp_path / "r.mcap"
        data = _ipc(pa.array([1.0, 2.0]))
        _write_recording(path, [("arm/state", 100, data), ("arm/battery", 101, data), ("arm/state", 110, data)])

        messages = self._read(path)

        assert sorted((m.topic, m.msg_type, m.timestamp_ns) for m in messages) == [
            ("arm/battery", "dora/value", 101),
            ("arm/state", "dora/joint", 100),
            ("arm/state", "dora/joint", 110),
        ]
        state = next(m for m in messages if m.topic == "arm/state")
        assert resolve_timestamp_ns(state.decoded, state.timestamp_ns) == 95
        assert state.size_bytes == len(data)

    def test_topic_and_time_filters(self, tmp_path: Path) -> None:
        path = tmp_path / "r.mcap"
        data = _ipc(pa.array([1.0]))
        _write_recording(path, [("arm/state", 100 + i, data) for i in range(4)] + [("arm/battery", 200, data)])

        messages = self._read(path, topics=["arm/state"], start_time_ns=1001, end_time_ns=1003)

        assert [m.timestamp_ns for m in messages] == [101, 102]
        assert all(hasattr(m.decoded, "header") for m in messages)

    def test_messages_that_arrived_out_of_order_are_reordered(self, tmp_path: Path) -> None:
        path = tmp_path / "r.mcap"
        sent = list(range(100, 130))
        arrived = [*sent[:3], *sent[4:9], sent[3], *sent[9:]]
        _write_recording(path, [("cam/image", t, _ipc(pa.array([t]))) for t in arrived])

        messages = self._read(path)

        assert [m.timestamp_ns for m in messages] == sent
        assert [m.decoded.data for m in messages] == sent

    def test_missing_metadata_does_not_prevent_reading(self, tmp_path: Path) -> None:
        path = tmp_path / "r.mcap"
        _write_recording(path, [("arm/state", 100, _ipc(pa.array([1.0])))], metadata=False)
        assert [resolve_timestamp_ns(m.decoded, m.timestamp_ns) for m in self._read(path)] == [100]

    def test_undecodable_data_names_the_file(self, tmp_path: Path) -> None:
        path = tmp_path / "broken.mcap"
        _write_recording(path, [("arm/state", 100, b"not arrow at all")])
        with pytest.raises(CorruptedMCAPError, match=r"broken\.mcap"):
            self._read(path)
