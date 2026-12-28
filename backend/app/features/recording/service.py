"""Recording through the recorder service.

The recorder holds the state of a recording, so that one survives a restart of
the backend. This service names recordings, writes their metadata, and starts
their analysis when they end, for whatever reason.
"""

from __future__ import annotations

import errno
import logging
import time
from collections.abc import Awaitable, Callable
from datetime import datetime
from pathlib import Path
from typing import TYPE_CHECKING

from app.features.recording.models import RecordingResult, RecordingState, StartedRecording
from app.features.recordings.meta import RecordingMeta, write_recording_meta
from app.features.recordings.scanner import QUALITY_REPORT_FILENAME
from app.infra.recorder import RecorderError

if TYPE_CHECKING:
    from app.infra.recorder import FinishedRecording, RecorderClient, RecorderStatus
    from app.settings import Settings
    from app.shared.log_manager import LogManager

logger = logging.getLogger(__name__)


class RecordingService:
    def __init__(
        self,
        settings: Settings,
        recorder: RecorderClient,
        log_manager: LogManager,
        analyze: Callable[[Path], Awaitable[None]],
    ) -> None:
        """Create the service.

        Args:
            analyze: Schedules the analysis of a finished recording.
        """
        self._output_dir = settings.output_dir
        self._default_topics = settings.default_topics
        # Stem of the YAML file path (e.g. "config/simulator.yaml" -> "simulator").
        self._recording_config_name = Path(settings.recording_config).stem
        self._recorder = recorder
        self._log_manager = log_manager
        self._analyze = analyze
        # The finished recording that has been taken care of last.
        self._handled_id: str | None = None
        self._is_stopping = False

    async def start(
        self,
        topics: list[str] | None = None,
        task_name: str | None = None,
        metadata: dict[str, str] | None = None,
    ) -> StartedRecording:
        """Start a recording.

        Args:
            topics: Topics to record. If None, default_topics is used.
            task_name: Task name. When provided, used as a prefix for the directory name.
            metadata: Pre-registered metadata (key -> value) persisted into recording_meta.json.

        Raises:
            AlreadyRecordingError: When a recording is already in progress.
            RecorderError: When recording cannot be started.
        """
        topics_to_record = topics if topics is not None else self._default_topics
        if not topics_to_record:
            raise RecorderError("No topics specified for recording")

        timestamp = datetime.now().strftime("%Y%m%d_%H%M%S")
        recording_id = f"{task_name}_{timestamp}" if task_name else timestamp
        active = await self._recorder.start(recording_id, topics_to_record)

        output_path = self._output_dir / active.id
        self._log_manager.add("info", f"Recording started ({len(topics_to_record)} topics) -> {active.id}")
        logger.info("Recording started: path=%s", output_path)
        # The recorder has created the directory by now.
        self._write_meta(output_path, task_name, metadata)
        return StartedRecording(output_path=output_path, start_time=datetime.fromtimestamp(active.started_at))

    async def stop(self) -> RecordingResult:
        """Stop the current recording and schedule its analysis.

        Raises:
            NotRecordingError: When no recording is in progress.
        """
        self._is_stopping = True
        try:
            finished = await self._recorder.stop()
            await self._handle_finished(finished)
        finally:
            self._is_stopping = False
        return RecordingResult(
            start_time=datetime.fromtimestamp(finished.started_at),
            end_time=datetime.fromtimestamp(finished.ended_at),
            output_path=self._output_dir / finished.id,
        )

    async def get_state(self) -> RecordingState:
        """Ask the recorder for the current state."""
        active = (await self._recorder.get_status()).recording
        if active is None:
            return RecordingState(is_recording=False)
        return RecordingState(
            is_recording=True,
            output_path=self._output_dir / active.id,
            start_time=datetime.fromtimestamp(active.started_at),
            elapsed_sec=max(0.0, time.time() - active.started_at),
        )

    async def on_status(self, status: RecorderStatus) -> None:
        """Take care of a recording that ended without a call of `stop`.

        That is the case when the robot or the recorder failed, or when the
        recording ended while the backend was not running.
        """
        finished = status.last_recording
        if finished is None or finished.id == self._handled_id or self._is_stopping:
            return
        output_path = self._output_dir / finished.id
        if not output_path.is_dir() or (output_path / QUALITY_REPORT_FILENAME).exists():
            self._handled_id = finished.id
            return
        await self._handle_finished(finished)

    async def _handle_finished(self, finished: FinishedRecording) -> None:
        self._handled_id = finished.id
        if finished.error is not None:
            self._log_manager.add("danger", f"Recording failed: {finished.error} -> {finished.id}")
            logger.error("Recording failed: %s (%s)", finished.id, finished.error)
            return
        duration = finished.ended_at - finished.started_at
        self._log_manager.add("info", f"Recording stopped ({duration:.1f}s) -> {finished.id}")
        logger.info("Recording stopped: %s", finished.id)
        for warning in finished.warnings:
            self._log_manager.add("warning", f"{finished.id}: {warning}")
        await self._analyze(self._output_dir / finished.id)

    def _write_meta(self, output_path: Path, task_name: str | None, metadata: dict[str, str] | None) -> None:
        """Write recording_meta.json. Reports the failure without aborting the recording."""
        try:
            write_recording_meta(
                output_path,
                RecordingMeta(
                    task_name=task_name,
                    recording_config_name=self._recording_config_name,
                    tags=[],
                    metadata=metadata or {},
                ),
            )
        except OSError as e:
            if e.errno == errno.ENOSPC:
                message = "Disk full: recording_meta.json could not be written; task name and metadata will be missing"
            else:
                message = f"Failed to write recording_meta.json: {e}"
            logger.warning(message)
            self._log_manager.add("danger", message)
