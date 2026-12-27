"""Observes topics on behalf of the backend (rclpy-independent).

Notes when messages arrive and hands out single messages on request. Judging
the data (rates, losses, gaps) is up to the backend.
"""

from __future__ import annotations

import io
import logging
import threading
import time
from collections.abc import Callable
from concurrent.futures import Future
from dataclasses import dataclass, field
from typing import Protocol

from mcap.writer import Writer

logger = logging.getLogger(__name__)

_SYSTEM_TOPICS = frozenset({"/parameter_events", "/rosout"})
_SYSTEM_TOPIC_PREFIXES = ("/events/",)


class Subscriber(Protocol):
    """Interface to the rclpy node."""

    def discover_topics(self) -> list[tuple[str, list[str]]]:
        """Return the names and types of all topics on the DDS domain."""
        ...

    def subscribe_topic(self, topic: str, msg_type: str, callback: Callable[[str, bytes], None]) -> str | None:
        """Subscribe to serialized messages. Returns the QoS reliability, or None for an unknown type."""
        ...

    def unsubscribe_topic(self, topic: str) -> None: ...

    def read_stamp_ns(self, msg_type: str, data: bytes) -> int | None:
        """`header.stamp` of a serialized message, or None when the type has none."""
        ...

    def message_definition(self, msg_type: str) -> str:
        """Full definition text of a message type."""
        ...


@dataclass
class _Subscription:
    msg_type: str
    qos: str
    # [arrival on the monotonic clock in seconds, header.stamp in ns] since the last `take_arrivals`.
    arrivals: list[tuple[float, int | None]] = field(default_factory=list)
    waiters: list[Future[bytes]] = field(default_factory=list)


@dataclass(frozen=True)
class TopicState:
    name: str
    type: str
    # "" while not subscribed.
    qos: str
    error: str | None


class Monitor:
    """Thread-safe: called from the rclpy thread and from API handlers."""

    def __init__(self, subscriber: Subscriber) -> None:
        self._subscriber = subscriber
        # RLock: creating a subscription may deliver a message on the same thread.
        self._lock = threading.RLock()
        self._discovered: dict[str, str] = {}
        # Wanted topics and whether their stamps are wanted too.
        self._wanted: dict[str, bool] = {}
        self._subscriptions: dict[str, _Subscription] = {}
        self._errors: dict[str, str] = {}

    def discover(self) -> None:
        """Look for new topics and subscribe to the wanted ones among them."""
        found = self._subscriber.discover_topics()
        with self._lock:
            for name, types in found:
                if name in _SYSTEM_TOPICS or name.startswith(_SYSTEM_TOPIC_PREFIXES):
                    continue
                self._discovered[name] = types[0] if types else "unknown"
            self._subscribe_wanted()

    def set_wanted(self, topics: dict[str, bool]) -> None:
        """Observe exactly these topics; those that do not exist yet follow once discovered."""
        with self._lock:
            for name in self._subscriptions.keys() - topics.keys():
                self._subscriber.unsubscribe_topic(name)
                self._cancel_waiters(self._subscriptions.pop(name))
            self._wanted = dict(topics)
            self._errors = {name: error for name, error in self._errors.items() if name in topics}
            self._subscribe_wanted()

    def topics(self) -> list[TopicState]:
        with self._lock:
            return [
                TopicState(
                    name=name,
                    type=msg_type,
                    qos=self._subscriptions[name].qos if name in self._subscriptions else "",
                    error=self._errors.get(name),
                )
                for name, msg_type in self._discovered.items()
            ]

    def take_arrivals(self) -> dict[str, list[tuple[float, int | None]]]:
        """Arrivals per topic since the previous call."""
        with self._lock:
            taken = {}
            for name, subscription in self._subscriptions.items():
                if subscription.arrivals:
                    taken[name] = subscription.arrivals
                    subscription.arrivals = []
            return taken

    def qos_overrides(self) -> dict[str, str]:
        """Publisher reliability of the observed topics, for `ros2 bag record`."""
        with self._lock:
            return {name: s.qos.lower() for name, s in self._subscriptions.items()}

    def next_message(self, topic: str) -> Future[bytes] | None:
        """The next message of an observed topic as a one-message MCAP, or None if it is not observed."""
        with self._lock:
            subscription = self._subscriptions.get(topic)
            if subscription is None:
                return None
            future: Future[bytes] = Future()
            subscription.waiters.append(future)
            return future

    def on_message(self, topic: str, data: bytes) -> None:
        now = time.monotonic()
        with self._lock:
            subscription = self._subscriptions.get(topic)
            if subscription is None:
                return
            stamp = self._subscriber.read_stamp_ns(subscription.msg_type, data) if self._wanted[topic] else None
            subscription.arrivals.append((now, stamp))
            waiters, subscription.waiters = subscription.waiters, []
        # A waiter that gave up has cancelled its future.
        waiters = [w for w in waiters if w.set_running_or_notify_cancel()]
        if not waiters:
            return
        try:
            mcap = self._to_mcap(topic, subscription.msg_type, data)
        except Exception as e:
            logger.warning("Cannot describe a message of %s: %s", topic, e)
            for waiter in waiters:
                waiter.set_exception(e)
            return
        for waiter in waiters:
            waiter.set_result(mcap)

    def _subscribe_wanted(self) -> None:
        """Subscribe to wanted topics that have been discovered. Needs the lock."""
        for name in self._wanted:
            msg_type = self._discovered.get(name)
            if name in self._subscriptions or msg_type is None:
                continue
            qos = self._subscriber.subscribe_topic(name, msg_type, self.on_message)
            if qos is None:
                self._errors[name] = f"unknown type {msg_type}"
                continue
            self._errors.pop(name, None)
            self._subscriptions[name] = _Subscription(msg_type, qos)
            logger.info("Subscribed to %s (%s, QoS: %s)", name, msg_type, qos)

    def _to_mcap(self, topic: str, msg_type: str, data: bytes) -> bytes:
        buffer = io.BytesIO()
        writer = Writer(buffer)
        writer.start(profile="ros2")
        definition = self._subscriber.message_definition(msg_type)
        schema_id = writer.register_schema(name=msg_type, encoding="ros2msg", data=definition.encode())
        channel_id = writer.register_channel(topic=topic, message_encoding="cdr", schema_id=schema_id)
        now = time.time_ns()
        writer.add_message(channel_id=channel_id, log_time=now, publish_time=now, data=data)
        writer.finish()  # type: ignore[no-untyped-call]
        return buffer.getvalue()

    @staticmethod
    def _cancel_waiters(subscription: _Subscription) -> None:
        for waiter in subscription.waiters:
            waiter.cancel()
