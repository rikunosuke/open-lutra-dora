"""rclpy node that discovers topics and subscribes to them (implements `Subscriber`)."""

import logging
from collections.abc import Callable
from functools import cache, partial
from pathlib import Path
from typing import Any

from rclpy.node import Node
from rclpy.qos import (
    QoSDurabilityPolicy,
    QoSHistoryPolicy,
    QoSProfile,
    QoSReliabilityPolicy,
)
from rclpy.serialization import deserialize_message
from rclpy.subscription import Subscription  # noqa: TC002 (regular import; not used to avoid a circular import)
from rosidl_runtime_py import get_interface_path
from rosidl_runtime_py.utilities import get_message

from recorder.definition import full_definition

logger = logging.getLogger(__name__)


class TopicMonitorNode(Node):  # type: ignore[misc]
    """Holds no logic of its own; messages are passed on in serialized form."""

    def __init__(self, *, qos_depth: int) -> None:
        super().__init__("topic_monitor")
        self._sub_map: dict[str, Subscription] = {}
        self._qos_depth = qos_depth

    def discover_topics(self) -> list[tuple[str, list[str]]]:
        result: list[tuple[str, list[str]]] = self.get_topic_names_and_types()
        return result

    def subscribe_topic(self, topic: str, msg_type: str, callback: Callable[[str, bytes], None]) -> str | None:
        """Subscribe with the QoS of the topic's publisher.

        Returns:
            The QoS reliability ("RELIABLE" or "BEST_EFFORT"), or None if
            importing the message type failed.
        """
        try:
            msg_class = _message_class(msg_type)
        except (ImportError, AttributeError, ValueError) as e:
            logger.warning("Failed to import message type: %s (%s)", msg_type, e)
            return None

        reliability = QoSReliabilityPolicy.BEST_EFFORT
        durability = QoSDurabilityPolicy.VOLATILE
        try:
            pub_info = self.get_publishers_info_by_topic(topic)
            if pub_info:
                pub_qos = pub_info[0].qos_profile
                reliability = pub_qos.reliability
                durability = pub_qos.durability
        except Exception:
            logger.warning("Failed to fetch QoS: %s (falling back to BEST_EFFORT)", topic)

        qos = QoSProfile(
            history=QoSHistoryPolicy.KEEP_LAST,
            depth=self._qos_depth,
            reliability=reliability,
            durability=durability,
        )
        self._sub_map[topic] = self.create_subscription(msg_class, topic, partial(callback, topic), qos, raw=True)
        return "RELIABLE" if reliability == QoSReliabilityPolicy.RELIABLE else "BEST_EFFORT"

    def unsubscribe_topic(self, topic: str) -> None:
        sub = self._sub_map.pop(topic, None)
        if sub is not None:
            self.destroy_subscription(sub)

    def read_stamp_ns(self, msg_type: str, data: bytes) -> int | None:
        msg_class = _message_class(msg_type)
        if "header" not in msg_class.get_fields_and_field_types():
            return None
        stamp = getattr(deserialize_message(data, msg_class).header, "stamp", None)
        return None if stamp is None else stamp.sec * 1_000_000_000 + stamp.nanosec

    def message_definition(self, msg_type: str) -> str:
        return _definition(msg_type)


@cache
def _message_class(msg_type: str) -> Any:
    return get_message(msg_type)


@cache
def _definition(msg_type: str) -> str:
    return full_definition(msg_type, lambda t: Path(get_interface_path(t)).read_text(encoding="utf-8"))
