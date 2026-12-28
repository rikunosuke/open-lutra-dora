"""Tests for TopicMonitorService."""

import pytest

from app.features.topics import TopicMonitorService
from app.shared.log_manager import LogManager
from tests.features.topics.conftest import make_event

JOINT = {"/joint_states": "sensor_msgs/msg/JointState"}


def _send(monitor: TopicMonitorService, start: float, count: int, interval: float) -> float:
    """Report `count` messages in events of 0.5 s, polling the statistics like the UI does. Returns the end time."""
    arrivals = [start + i * interval for i in range(count)]
    now = start
    while arrivals:
        now += 0.5
        batch = [(t, None) for t in arrivals if t <= now]
        arrivals = arrivals[len(batch) :]
        monitor.on_event(make_event(now, JOINT, {"/joint_states": batch}))
        monitor.get_topic_stats()
    return now


def _messages(log_manager: LogManager) -> list[str]:
    return [log.message for log in log_manager.get_logs()[0]]


class TestTopics:
    """Which topics have statistics and which are only listed."""

    def test_initial_state(self, monitor: TopicMonitorService, log_manager: LogManager) -> None:
        assert monitor.get_topic_stats() == []
        assert monitor.get_discovered_topics() == []
        assert "Topic monitoring started" in _messages(log_manager)

    def test_wanted_topics_are_subscribed_and_others_listed(self, monitor: TopicMonitorService) -> None:
        monitor.on_event(make_event(1.0, JOINT | {"/camera/image": "sensor_msgs/msg/Image", "cam/raw": None}))

        stats = monitor.get_topic_stats()
        assert [(s.name, s.msg_type, s.qos_reliability) for s in stats] == [
            ("/joint_states", "sensor_msgs/msg/JointState", "RELIABLE")
        ]
        listed = monitor.get_discovered_topics()
        assert [(t.name, t.msg_type) for t in listed] == [
            ("/camera/image", "sensor_msgs/msg/Image"),
            ("cam/raw", "unknown"),
        ]

    def test_failed_subscription_is_reported_once(self, monitor: TopicMonitorService, log_manager: LogManager) -> None:
        for time in (1.0, 1.5):
            monitor.on_event(make_event(time, {"/joint_states": "vendor/msg/X"}, error="unknown type vendor/msg/X"))

        assert monitor.get_topic_stats() == []
        assert _messages(log_manager).count("Cannot subscribe: unknown type vendor/msg/X") == 1

    def test_update_subscriptions(self, monitor: TopicMonitorService) -> None:
        monitor.on_event(make_event(1.0, JOINT | {"/camera/image": "sensor_msgs/msg/Image"}))

        assert monitor.update_subscriptions(["/camera/image", "/not_there"]) == ["/camera/image"]
        assert monitor.wanted_topics == {"/camera/image": None, "/not_there": None}
        assert [t.name for t in monitor.get_discovered_topics()] == ["/joint_states"]

    def test_wanted_topics_name_their_sensor_time(self, log_manager: LogManager) -> None:
        monitor = TopicMonitorService(["arm/state"], log_manager, resolve_stamp=lambda name: f"stamp of {name}")
        assert monitor.wanted_topics == {"arm/state": "stamp of arm/state"}

    def test_type_can_be_recognized_later(self, monitor: TopicMonitorService) -> None:
        monitor.on_event(make_event(1.0, {"/joint_states": None}))
        assert monitor.untyped_topics == []
        monitor.on_event(make_event(1.5, {"/joint_states": None}, {"/joint_states": [(1.2, None)]}))
        assert monitor.untyped_topics == ["/joint_states"]

        monitor.set_topic_type("/joint_states", "dora/joint")
        monitor.set_topic_type("/gone", "dora/joint")

        assert monitor.untyped_topics == []
        assert monitor.get_topic_stats()[0].msg_type == "dora/joint"

    @pytest.mark.parametrize(("hz", "is_fixed"), [(100.0, True), (None, False)])
    def test_expected_hz_fixes_the_baseline(self, log_manager: LogManager, hz: float | None, is_fixed: bool) -> None:
        monitor = TopicMonitorService(["/joint_states"], log_manager, resolve_expected_hz=lambda _name: hz)
        monitor.on_event(make_event(1.0, JOINT))
        stats = monitor.get_topic_stats()[0]
        assert (stats.baseline_hz, stats.baseline_fixed) == (hz, is_fixed)


class TestStatistics:
    def test_rate_does_not_depend_on_when_events_are_polled(self, monitor: TopicMonitorService) -> None:
        _send(monitor, start=100.0, count=1000, interval=0.01)
        stats = monitor.get_topic_stats()[0]
        assert stats.actual_hz == pytest.approx(100.0, rel=0.03)
        assert stats.message_count == 1000
        assert stats.status == "ok"

    def test_baseline_is_learned(self, monitor: TopicMonitorService, log_manager: LogManager) -> None:
        _send(monitor, start=100.0, count=80, interval=0.1)
        assert monitor.get_topic_stats()[0].baseline_hz == pytest.approx(10.0, abs=0.5)
        assert any("Baseline Hz" in m for m in _messages(log_manager))

    def test_losses_are_counted_from_sensor_times(self, log_manager: LogManager) -> None:
        monitor = TopicMonitorService(
            ["/joint_states"],
            log_manager,
            resolve_expected_hz=lambda _name: 10.0,
            resolve_stamp=lambda _name: "header.stamp",
        )
        # Every fifth message is missing; arrival times say nothing about it.
        stamps = [i * 100_000_000 for i in range(1, 31) if i % 5]
        arrivals = [(100.0 + i * 0.125, stamp) for i, stamp in enumerate(stamps)]
        monitor.on_event(make_event(103.0, JOINT, {"/joint_states": arrivals}))
        assert monitor.get_topic_stats()[0].loss_rate == pytest.approx(0.17, abs=0.02)

    def test_messages_of_other_topics_are_ignored(self, monitor: TopicMonitorService) -> None:
        monitor.on_event(make_event(1.0, JOINT, {"/other": [(0.9, None)]}))
        assert monitor.get_topic_stats()[0].message_count == 0

    def test_a_gap_is_recorded(self, monitor: TopicMonitorService, log_manager: LogManager) -> None:
        monitor.on_event(make_event(100.0, JOINT, {"/joint_states": [(99.0, None)]}))
        monitor.on_event(make_event(105.0, JOINT, {"/joint_states": [(104.0, None)]}))
        assert "/joint_states: detected a gap of 5.0s" in _messages(log_manager)
        stats = monitor.get_topic_stats()[0]
        assert stats.status == "ok"
        assert stats.continuity_score < 1.0

    def test_gaps_are_limited(self, monitor: TopicMonitorService) -> None:
        arrivals = [(100.0 + 5 * i, None) for i in range(30)]
        monitor.on_event(make_event(250.0, JOINT, {"/joint_states": arrivals}))
        assert len(monitor._topic_stats["/joint_states"].gaps) == 20

    def test_a_stalled_topic_is_reported_until_its_status_shows_it(
        self, monitor: TopicMonitorService, log_manager: LogManager
    ) -> None:
        def stall_reports() -> int:
            return sum("no data for" in m for m in _messages(log_manager))

        monitor.on_event(make_event(100.0, JOINT, {"/joint_states": [(100.0, None)]}))
        assert stall_reports() == 0
        monitor.on_event(make_event(104.0, JOINT))
        monitor.on_event(make_event(104.5, JOINT))
        assert stall_reports() == 1
        monitor.on_event(make_event(105.0, JOINT))
        assert stall_reports() == 2

        assert monitor.get_topic_stats()[0].status == "danger"
        monitor.on_event(make_event(106.0, JOINT))
        assert stall_reports() == 2


class TestReset:
    def test_reset_baseline_learns_again(self, monitor: TopicMonitorService, log_manager: LogManager) -> None:
        _send(monitor, start=100.0, count=80, interval=0.1)

        monitor.reset_baseline()

        stats = monitor.get_topic_stats()[0]
        assert (stats.baseline_hz, stats.message_count, stats.loss_rate) == (None, 0, 0.0)
        assert any("reset" in m for m in _messages(log_manager))
        _send(monitor, start=200.0, count=160, interval=0.05)
        assert monitor.get_topic_stats()[0].baseline_hz == pytest.approx(20.0, abs=1.0)

    def test_reset_baseline_keeps_a_fixed_one(self, log_manager: LogManager) -> None:
        monitor = TopicMonitorService(["/joint_states"], log_manager, resolve_expected_hz=lambda _name: 100.0)
        monitor.on_event(make_event(1.0, JOINT))
        monitor.reset_baseline()
        assert monitor.get_topic_stats()[0].baseline_hz == 100.0

    def test_a_restarted_recorder_may_have_an_earlier_clock(
        self, monitor: TopicMonitorService, log_manager: LogManager
    ) -> None:
        _send(monitor, start=1000.0, count=80, interval=0.1)
        monitor.reset_timing()
        assert monitor.get_topic_stats()[0].status == "inactive"

        _send(monitor, start=1.0, count=80, interval=0.1)

        stats = monitor.get_topic_stats()[0]
        assert stats.status == "ok"
        assert stats.actual_hz == pytest.approx(10.0, abs=1.0)
        assert not any("gap" in m for m in _messages(log_manager))

    def test_pause_ignores_messages_and_resume_starts_over(
        self, monitor: TopicMonitorService, log_manager: LogManager
    ) -> None:
        end = _send(monitor, start=100.0, count=80, interval=0.1)
        baseline = monitor.get_topic_stats()[0].baseline_hz

        monitor.pause()
        _send(monitor, start=end + 10, count=10, interval=0.1)
        assert monitor.get_topic_stats()[0].message_count == 80
        monitor.resume()
        _send(monitor, start=end + 20, count=10, interval=0.1)

        stats = monitor.get_topic_stats()[0]
        assert (stats.message_count, stats.baseline_hz) == (10, baseline)
        messages = _messages(log_manager)
        assert "Real-time monitoring paused" in messages
        assert "Real-time monitoring resumed" in messages
        assert not any("gap" in m for m in messages)


class TestLiveMode:
    def test_only_one_topic_is_live(self, monitor: TopicMonitorService) -> None:
        monitor.on_event(make_event(1.0, JOINT | {"/arm": "sensor_msgs/msg/JointState"}))
        monitor.update_subscriptions(["/joint_states", "/arm"])
        assert not monitor.is_live("/arm")

        assert monitor.start_live("/joint_states")
        assert monitor.start_live("/arm")
        monitor.stop_live("/joint_states")

        assert (monitor.is_live("/joint_states"), monitor.is_live("/arm")) == (False, True)
        monitor.stop_live("/arm")
        assert not monitor.is_live("/arm")

    def test_unknown_topic_cannot_be_live(self, monitor: TopicMonitorService) -> None:
        assert not monitor.start_live("/missing")
