"""Keeps the services up to date with what the recorder reports."""

import asyncio
import logging

from app.features.recording import RecordingService
from app.features.topics import TopicMonitorService
from app.infra.mcap import CorruptedMCAPError, read_live_message
from app.infra.recorder import RecorderClient, RecorderError
from app.shared.log_manager import LogManager

logger = logging.getLogger(__name__)

_RETRY_INTERVAL_SEC = 2.0


async def follow_recorder(
    recorder: RecorderClient,
    monitor: TopicMonitorService,
    recording: RecordingService,
    log_manager: LogManager,
) -> None:
    """Pass on the recorder's events, reconnecting whenever it is not available. Never returns."""
    reported: str | None = None
    while True:
        problem: str | None = None
        try:
            await recorder.set_subscriptions(monitor.wanted_topics)
            monitor.reset_timing()
            async for event in recorder.events():
                if event.connected and reported is not None:
                    log_manager.add("info", "Connected to the robot again")
                    reported = None
                if event.connection_error is not None and event.connection_error != reported:
                    reported = event.connection_error
                    log_manager.add("warning", f"Not connected to the robot: {reported}")
                monitor.on_event(event)
                await recording.on_status(event)
                await _recognize_types(recorder, monitor)
            problem = "The recorder service ended the connection"
        except RecorderError as e:
            problem = str(e)
        except Exception as e:
            # The service has to keep following the recorder whatever happens.
            logger.exception("Failed to process the recorder's events")
            problem = f"Failed to process the recorder's events ({type(e).__name__})"
        monitor.reset_timing()
        if problem != reported:
            reported = problem
            log_manager.add("danger", problem)
            logger.warning(problem)
        await asyncio.sleep(_RETRY_INTERVAL_SEC)


async def _recognize_types(recorder: RecorderClient, monitor: TopicMonitorService) -> None:
    """Look at one message of each topic that has no declared type (dora)."""
    for topic in monitor.untyped_topics:
        data = await recorder.next_message(topic)
        if data is not None:
            try:
                msg_type = read_live_message(data).msg_type
            except CorruptedMCAPError as e:
                logger.warning("Cannot read a message of %s: %s", topic, e)
                msg_type = "unreadable"
            monitor.set_topic_type(topic, msg_type)
