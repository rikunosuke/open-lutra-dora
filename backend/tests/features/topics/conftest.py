"""Shared fixtures for the topic monitoring tests."""

import pytest

from app.features.topics import TopicMonitorService
from app.infra.recorder import Arrival, RecorderEvent, RecorderTopic
from app.shared.log_manager import LogManager


def make_event(
    time: float,
    topics: dict[str, str | None],
    messages: dict[str, list[Arrival]] | None = None,
    *,
    qos: str = "RELIABLE",
    error: str | None = None,
) -> RecorderEvent:
    return RecorderEvent(
        connected=True,
        recording=None,
        last_recording=None,
        time=time,
        topics=[RecorderTopic(name=name, type=msg_type, qos=qos, error=error) for name, msg_type in topics.items()],
        messages=messages or {},
    )


@pytest.fixture
def log_manager() -> LogManager:
    return LogManager(max_entries=100)


@pytest.fixture
def monitor(log_manager: LogManager) -> TopicMonitorService:
    return TopicMonitorService(subscribed_topics=["/joint_states"], log_manager=log_manager, gap_threshold_sec=3.0)
