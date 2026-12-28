"""Topic monitoring service.

Turns the arrivals reported by the recorder into live statistics (rates, gaps,
losses). Runs on the event loop only, so it needs no locking.
"""

from __future__ import annotations

import logging
from collections.abc import Callable
from typing import TYPE_CHECKING

from app.features.topics.models import GapRecord, TopicStats
from app.features.topics.schemas import (
    DiscoveredTopic,
    TopicInfo,
)

if TYPE_CHECKING:
    from app.infra.recorder import RecorderEvent, RecorderTopic
    from app.shared.log_manager import LogManager

logger = logging.getLogger(__name__)

_UNKNOWN_TYPE = "unknown"
_GAP_CHECK_INTERVAL_SEC = 1.0


class TopicMonitorService:
    """Live statistics of the subscribed topics.

    Time is the recorder's clock as of its latest event: every arrival up to
    that moment is known, so rates do not depend on how fast events travel.
    """

    def __init__(
        self,
        subscribed_topics: list[str],
        log_manager: LogManager,
        *,
        gap_threshold_sec: float = 3.0,
        resolve_expected_hz: Callable[[str], float | None] | None = None,
        resolve_stamp: Callable[[str], str | None] | None = None,
    ) -> None:
        """Create the service.

        Args:
            resolve_stamp: Names the message parameter with the sensor time of a
                topic. Losses are then counted from sensor times where present.
        """
        self._topic_stats: dict[str, TopicStats] = {}
        self._log_manager = log_manager
        self._wanted = set(subscribed_topics)
        self._discovered: dict[str, RecorderTopic] = {}
        # Topics whose subscription failure has been reported.
        self._failed: set[str] = set()
        self._gap_threshold_sec = gap_threshold_sec
        self._resolve_expected_hz = resolve_expected_hz
        self._resolve_stamp = resolve_stamp
        self._now = 0.0
        self._next_gap_check = 0.0
        self._live_topic: str | None = None
        self._paused = False

        self._log_manager.add("info", "Topic monitoring started")
        logger.info("TopicMonitorService initialized; monitoring %d topics", len(subscribed_topics))

    @property
    def wanted_topics(self) -> dict[str, str | None]:
        """Topics the recorder should observe, with the parameter that holds their sensor time."""
        return {name: self._resolve_stamp(name) if self._resolve_stamp else None for name in sorted(self._wanted)}

    @property
    def untyped_topics(self) -> list[str]:
        """Topics that deliver messages but whose type the recorder does not know."""
        return [s.name for s in self._topic_stats.values() if s.msg_type == _UNKNOWN_TYPE and s.message_count > 0]

    def get_topic_stats(self) -> list[TopicInfo]:
        """Return statistics for every subscribed topic.

        Advances dynamic baseline learning and refreshes caches in bulk before
        producing the API response. Learning runs before the cache refresh so
        a freshly locked-in baseline feeds this tick's status / loss_rate.
        Used by: GET /api/topics, GET /api/topics/stream.
        """
        for s in self._topic_stats.values():
            learned = s.maybe_learn_baseline(self._now)
            if learned is not None:
                self._log_manager.add(
                    "info",
                    f"Baseline Hz for {s.name}: {learned:.0f}Hz (dynamic learning)",
                    s.name,
                )
                logger.info("Baseline Hz for %s: %.1f (dynamic learning)", s.name, learned)
            s.refresh_cache(self._now)
        return [s.to_api() for s in self._topic_stats.values()]

    def get_discovered_topics(self) -> list[DiscoveredTopic]:
        """Return topics that have been discovered but not yet subscribed.

        Used by: GET /api/topics, GET /api/topics/stream.
        """
        return [
            DiscoveredTopic(name=topic.name, msg_type=topic.type or _UNKNOWN_TYPE, is_subscribed=False)
            for topic in self._discovered.values()
            if topic.name not in self._topic_stats
        ]

    def is_live(self, topic_name: str) -> bool:
        """Return whether the given topic is currently in Live mode.

        Used by: GET /api/topics/image/stream, GET /api/topics/live/stream.
        """
        return self._live_topic == topic_name

    def start_live(self, topic_name: str) -> bool:
        """Start Live mode for the given topic, ending it for any other.

        Used by: POST /api/topics/live/start.
        """
        if topic_name not in self._topic_stats:
            return False
        self._live_topic = topic_name
        self._log_manager.add("info", f"{topic_name}: Live mode started", topic_name)
        return True

    def stop_live(self, topic_name: str) -> None:
        """Stop Live mode.

        Used by: POST /api/topics/live/stop.
        """
        if self._live_topic == topic_name:
            self._live_topic = None
            self._log_manager.add("info", f"{topic_name}: Live mode stopped", topic_name)

    def reset_baseline(self) -> None:
        """Reset dynamically learned baseline Hz values and quality metrics.

        Topics with a fixed baseline (from YAML config) keep their baseline Hz;
        only dynamically learned topics restart learning.
        Used by: POST /api/topics/reset-baseline.
        """
        for stats in self._topic_stats.values():
            if not stats.baseline_fixed:
                stats.baseline_hz = None
        self.reset_timing()
        self._log_manager.add("info", "Baseline Hz reset (dynamically learned topics will restart learning)")
        logger.info("Baseline Hz reset (fixed baselines preserved)")

    def pause(self) -> None:
        """Pause real-time monitoring by ignoring what the recorder reports.

        Used by: POST /api/topics/pause.
        """
        self._paused = True
        self._log_manager.add("info", "Real-time monitoring paused")
        logger.info("Real-time monitoring paused")

    def resume(self) -> None:
        """Resume real-time monitoring.

        Resets timing-related metrics so that elapsed pause time does not
        produce false missing-rate or gap detections (baseline_hz is kept).
        Used by: POST /api/topics/resume.
        """
        self.reset_timing()
        self._paused = False
        self._log_manager.add("info", "Real-time monitoring resumed")
        logger.info("Real-time monitoring resumed")

    def update_subscriptions(self, topics: list[str]) -> list[str]:
        """Dynamically update the set of subscribed topics.

        Used by: PUT /api/topics/subscriptions.

        Returns:
            List of topic names currently subscribed.
        """
        self._wanted = set(topics)
        for name in self._topic_stats.keys() - self._wanted:
            del self._topic_stats[name]
            self._log_manager.add("info", f"Unsubscribed from {name}", name)
            logger.info("Unsubscribed from %s", name)
        self._failed &= self._wanted
        self._subscribe_wanted()
        return sorted(self._topic_stats)

    def reset_timing(self) -> None:
        """Start all measurements over, e.g. because the recorder's clock is a different one."""
        for stats in self._topic_stats.values():
            self._reset_stats_timing(stats)
        self._next_gap_check = 0.0

    def set_topic_type(self, topic_name: str, msg_type: str) -> None:
        """Note the type of a topic that was recognized from its data."""
        if topic_name in self._topic_stats:
            self._topic_stats[topic_name].msg_type = msg_type

    def on_event(self, event: RecorderEvent) -> None:
        """Take over the topics and arrivals that the recorder reports."""
        self._discovered = {topic.name: topic for topic in event.topics}
        self._subscribe_wanted()
        if self._paused:
            return
        self._now = event.time
        for name, arrivals in event.messages.items():
            stats = self._topic_stats.get(name)
            if stats is None:
                continue
            for arrived_at, stamp_ns in arrivals:
                self._on_arrival(stats, arrived_at, None if stamp_ns is None else stamp_ns / 1e9)
        if self._now >= self._next_gap_check:
            self._next_gap_check = self._now + _GAP_CHECK_INTERVAL_SEC
            self._check_gaps()

    def _on_arrival(self, stats: TopicStats, now: float, stamp: float | None) -> None:
        """Update statistics and detect gaps.

        now: arrival time, used for stall detection (no message also means no
        stamp), frequency computation, and window bookkeeping.
        stamp: sensor time, used for loss detection, where per-interval
        thresholding needs a jitter-free value.
        """
        if stats.first_received_at is None:
            stats.first_received_at = now

        if stats.message_count > 0:
            gap = now - stats._last_msg_time
            if gap > self._gap_threshold_sec:
                stats.total_gap_sec += gap
                stats.gaps.append(GapRecord(timestamp=now, duration=gap))
                if len(stats.gaps) > 20:
                    stats.gaps = stats.gaps[-20:]
                self._log_manager.add("danger", f"{stats.name}: detected a gap of {gap:.1f}s", stats.name)

        stats._last_msg_time = now
        stats.on_stamp(now, stamp)
        stats.message_count += 1
        stats.tick_loss_window(now)

    def _check_gaps(self) -> None:
        """Report topics that have stalled, until their status shows it."""
        for stats in self._topic_stats.values():
            if stats.message_count == 0:
                continue
            gap = self._now - stats._last_msg_time
            if gap > self._gap_threshold_sec and stats.status != "danger":
                self._log_manager.add("danger", f"{stats.name}: no data for {gap:.1f}s", stats.name)

    def _subscribe_wanted(self) -> None:
        """Start statistics for wanted topics that the robot has, and keep their QoS up to date."""
        for name in self._wanted:
            topic = self._discovered.get(name)
            if topic is None:
                continue
            if topic.error is not None:
                if name not in self._failed:
                    self._failed.add(name)
                    self._log_manager.add("warning", f"Cannot subscribe: {topic.error}", name)
                continue
            stats = self._topic_stats.get(name)
            if stats is None:
                self._topic_stats[name] = stats = self._create_stats(topic)
            stats.qos_reliability = topic.qos

    def _create_stats(self, topic: RecorderTopic) -> TopicStats:
        baseline_hz = self._resolve_expected_hz(topic.name) if self._resolve_expected_hz else None
        stats = TopicStats(
            name=topic.name,
            msg_type=topic.type or _UNKNOWN_TYPE,
            is_subscribed=True,
            baseline_hz=baseline_hz,
            baseline_fixed=baseline_hz is not None,
            _gap_threshold_sec=self._gap_threshold_sec,
            stamp_quality=self._resolve_stamp is not None,
        )
        hz_info = f", baseline Hz: {baseline_hz:.0f}Hz (fixed)" if baseline_hz is not None else ""
        self._log_manager.add("info", f"Subscribed to {topic.name} ({stats.msg_type}{hz_info})", topic.name)
        logger.info("Subscribed to %s (%s)", topic.name, stats.msg_type)
        return stats

    @staticmethod
    def _reset_stats_timing(stats: TopicStats) -> None:
        stats.message_count = 0
        stats.first_received_at = None
        stats.total_gap_sec = 0.0
        stats.gaps.clear()
        stats._window_start = 0.0
        stats._window_count = 0
        stats._last_loss_rate = 0.0
        stats._last_drop_count = 0
        stats._last_msg_time = 0.0
        stats._last_stamp = 0.0
        stats._stamp_window_start = 0.0
        stats._stamp_loss_count = 0
        stats._stamp_msg_count = 0
        stats._hz_count = 0
        stats._hz_count_start = 0.0
        stats._learner.reset()
        stats._cached_actual_hz = 0.0
        stats._cached_at = 0.0
        stats._cached_status = "inactive"
