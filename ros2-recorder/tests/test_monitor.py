"""Tests for Monitor."""

import io
from collections.abc import Callable
from unittest.mock import MagicMock

import pytest
from mcap.reader import make_reader

from recorder.monitor import Monitor

TYPES = {"/arm": "vendor/msg/Arm", "/cam": "sensor_msgs/msg/Image"}


@pytest.fixture
def subscriber() -> MagicMock:
    subscriber = MagicMock()
    subscriber.discover_topics.return_value = [
        *((name, [msg_type]) for name, msg_type in TYPES.items()),
        ("/untyped", []),
        ("/rosout", ["rcl_interfaces/msg/Log"]),
        ("/events/write_split", ["rosbag2_interfaces/msg/WriteSplitEvent"]),
    ]
    subscriber.subscribe_topic.return_value = "BEST_EFFORT"
    subscriber.read_stamp_ns.return_value = 7
    subscriber.message_definition.return_value = "uint8 x"
    return subscriber


@pytest.fixture
def monitor(subscriber: MagicMock) -> Monitor:
    monitor = Monitor(subscriber)
    monitor.set_wanted({"/arm": True})
    monitor.discover()
    return monitor


def test_topics_are_listed_without_those_of_ros_itself(monitor: Monitor) -> None:
    assert [(t.name, t.type, t.qos) for t in monitor.topics()] == [
        ("/arm", "vendor/msg/Arm", "BEST_EFFORT"),
        ("/cam", "sensor_msgs/msg/Image", ""),
        ("/untyped", "unknown", ""),
    ]
    assert monitor.qos_overrides() == {"/arm": "best_effort"}


def test_subscriptions_follow_the_wanted_topics(monitor: Monitor, subscriber: MagicMock) -> None:
    waiting = monitor.next_message("/arm")
    monitor.set_wanted({"/cam": False, "/not_there": False})
    monitor.discover()

    subscriber.unsubscribe_topic.assert_called_once_with("/arm")
    assert [c.args[0] for c in subscriber.subscribe_topic.call_args_list] == ["/arm", "/cam"]
    assert waiting is not None
    assert waiting.cancelled()


def test_an_unknown_type_is_reported(subscriber: MagicMock) -> None:
    subscriber.subscribe_topic.return_value = None
    monitor = Monitor(subscriber)
    monitor.discover()
    monitor.set_wanted({"/arm": False})
    assert monitor.topics()[0].error == "unknown type vendor/msg/Arm"

    subscriber.subscribe_topic.return_value = "RELIABLE"
    monitor.discover()
    assert monitor.topics()[0].error is None


def test_arrivals_are_taken_once(monitor: Monitor) -> None:
    monitor.set_wanted({"/arm": True, "/cam": False})
    monitor.on_message("/arm", b"a")
    monitor.on_message("/arm", b"b")
    monitor.on_message("/cam", b"c")
    monitor.on_message("/gone", b"d")

    taken = monitor.take_arrivals()

    assert [stamp for _, stamp in taken["/arm"]] == [7, 7]
    assert taken["/arm"][0][0] <= taken["/arm"][1][0]
    assert [stamp for _, stamp in taken["/cam"]] == [None]
    assert taken.keys() == {"/arm", "/cam"}
    assert monitor.take_arrivals() == {}


def test_next_message_is_an_mcap_for_everybody_who_waits(monitor: Monitor) -> None:
    gave_up, first, second = (monitor.next_message("/arm") for _ in range(3))
    assert gave_up is not None and first is not None and second is not None
    gave_up.cancel()

    monitor.on_message("/arm", b"payload")
    monitor.on_message("/arm", b"later")

    assert first.result(0) == second.result(0)
    [(schema, channel, message)] = make_reader(io.BytesIO(first.result(0))).iter_messages()
    assert schema is not None
    assert (schema.name, schema.encoding, schema.data) == ("vendor/msg/Arm", "ros2msg", b"uint8 x")
    assert (channel.topic, channel.message_encoding, message.data) == ("/arm", "cdr", b"payload")
    assert monitor.next_message("/cam") is None


def test_a_type_without_definition_fails_the_request_only(monitor: Monitor, subscriber: MagicMock) -> None:
    subscriber.message_definition.side_effect = LookupError("no .msg file")
    future = monitor.next_message("/arm")
    assert future is not None
    monitor.on_message("/arm", b"x")
    with pytest.raises(LookupError):
        future.result(0)
    assert len(monitor.take_arrivals()["/arm"]) == 1


def test_a_message_may_arrive_while_subscribing(subscriber: MagicMock) -> None:
    def subscribe(topic: str, _msg_type: str, callback: Callable[[str, bytes], None]) -> str:
        callback(topic, b"early")
        return "RELIABLE"

    subscriber.subscribe_topic.side_effect = subscribe
    monitor = Monitor(subscriber)
    monitor.discover()
    monitor.set_wanted({"/arm": False})
    assert monitor.take_arrivals() == {}
