"""Subprocess-based ROS2 bag recording.

Records ROS2 topics in a separate process.
Memory is isolated to the subprocess, so long recordings stay safe.
"""

from __future__ import annotations

import errno
import logging
import shutil
import signal
import subprocess
import threading
import time
from pathlib import Path
from typing import TYPE_CHECKING

from recorder.command import ROS2Command, ROS2CommandError
from recorder.models import (
    ActiveRecording,
    AlreadyRecordingError,
    FinishedRecording,
    NotRecordingError,
    RecorderError,
)
from recorder.qos import QoSOverrideFile

if TYPE_CHECKING:
    from recorder.record_process import RecordProcess
    from recorder.settings import Settings

logger = logging.getLogger(__name__)

# Long enough for `ros2 bag record` to flush the MCAP after SIGINT.
_STOP_TIMEOUT_SEC = 10


def _free_disk_bytes(path: Path) -> int | None:
    """Return the free bytes of the filesystem containing `path`.

    Returns None when the path cannot be inspected (e.g. it does not exist),
    so callers can skip the disk hint instead of failing.
    """
    try:
        return shutil.disk_usage(path).free
    except OSError:
        return None


def _disk_space_suffix(path: Path) -> str:
    """Suffix naming the free space at `path` for disk-related error messages.

    Recording failures caused by a full disk are hard to diagnose from generic
    errors, so storage-adjacent messages append the current free space of the
    output volume. Returns ' — free disk space: X GB at <path>', or '' when
    the free space cannot be determined.
    """
    free = _free_disk_bytes(path)
    if free is None:
        return ""
    return f" — free disk space: {free / 1_000_000_000:.1f} GB at {path}"


class BagRecorder:
    """Records topics to MCAP using `ros2 bag record --start-paused -s mcap`.

    `--start-paused` ensures recording begins only after DDS discovery
    completes, preventing message loss at the start of the recording.

    `start` and `stop` block for seconds, so they are called from worker
    threads; the lock keeps them and the crash check in `status` apart.
    """

    def __init__(self, settings: Settings, ros2: ROS2Command) -> None:
        self._output_dir = settings.output_dir
        self._discovery_timeout = settings.config.recording_discovery_timeout
        self._start_delay_sec = settings.config.recording_start_delay_sec
        self._ros2 = ros2

        self._lock = threading.Lock()
        self._process: RecordProcess | None = None
        self._qos_file: QoSOverrideFile | None = None
        self._active: ActiveRecording | None = None
        self._last: FinishedRecording | None = None

    def start(self, recording_id: str, topics: list[str], qos_overrides: dict[str, str]) -> ActiveRecording:
        """Start recording into `<output_dir>/<recording_id>`.

        Launches the recorder process with `--start-paused`, then begins
        recording once DDS discovery has confirmed all topic connections
        (or after the discovery timeout elapses).

        Args:
            recording_id: Name of the directory to create.
            topics: Topics to record.
            qos_overrides: Mapping of topic name -> reliability ("reliable"/"best_effort"),
                as detected from the publishers.

        Raises:
            AlreadyRecordingError: When a recording is already in progress.
            RecorderError: When recording cannot be started.
        """
        with self._lock:
            self._detect_crash()
            if self._active is not None:
                raise AlreadyRecordingError("Already recording")
            try:
                self._process = self._launch(self._output_dir / recording_id, topics, qos_overrides)
            except RecorderError:
                self._release_qos_file()
                raise
            self._active = ActiveRecording(id=recording_id, started_at=time.time())
            logger.info("Recording started: %s", recording_id)
            return self._active

    def stop(self) -> FinishedRecording:
        """Stop the current recording and wait until its files are closed.

        Raises:
            NotRecordingError: When no recording is in progress.
        """
        with self._lock:
            self._detect_crash()
            if self._active is None or self._process is None:
                raise NotRecordingError("Not currently recording")
            ended_at = time.time()
            warnings = []
            logger.info("Stopping recording: %s", self._active.id)
            self._process.process.send_signal(signal.SIGINT)
            try:
                self._process.process.wait(timeout=_STOP_TIMEOUT_SEC)
            except subprocess.TimeoutExpired:
                warnings.append("The recorder process did not stop in time and was killed; the end may be missing")
                logger.warning(warnings[0])
                self._process.process.kill()
                self._process.process.wait()
            return self._finish(self._active, ended_at, warnings=warnings, error=None)

    def status(self) -> tuple[ActiveRecording | None, FinishedRecording | None]:
        """The recording in progress and the one that ended last.

        Also notices when the recorder process has died. That check is skipped
        while a start or stop is running.
        """
        if self._lock.acquire(blocking=False):
            try:
                self._detect_crash()
            finally:
                self._lock.release()
        return self._active, self._last

    def _launch(self, output_path: Path, topics: list[str], qos_overrides: dict[str, str]) -> RecordProcess:
        try:
            self._output_dir.mkdir(parents=True, exist_ok=True)
        except OSError as e:
            if e.errno == errno.ENOSPC:
                raise RecorderError(
                    f"Disk full: cannot create the output directory {self._output_dir}. Free up space and try again."
                ) from e
            raise RecorderError(f"Failed to create output directory: {e}") from e

        # A recorder on a hard-full disk often survives (creating 0-byte files
        # still succeeds) and silently records nothing.
        if _free_disk_bytes(self._output_dir) == 0:
            raise RecorderError(
                f"Disk full: no free disk space left at {self._output_dir}. Free up space before starting a recording."
            )

        # The file has to exist until the recording ends.
        self._qos_file = QoSOverrideFile(qos_overrides) if qos_overrides else None
        try:
            process = self._ros2.bag_record(
                output_path=output_path,
                topics=topics,
                qos_args=self._qos_file.to_args() if self._qos_file else [],
            )
        except ROS2CommandError as e:
            raise RecorderError(str(e)) from e

        self._wait_and_resume(process, topics)

        # A recorder that dies this early failed to create the bag (a full disk
        # is the most common cause); report it instead of returning success.
        returncode = process.process.poll()
        if returncode is not None:
            process.cleanup()
            raise RecorderError(
                f"Recorder process exited during startup (exit code={returncode}); "
                f"no recording was started{_disk_space_suffix(self._output_dir)}. "
                "A full disk is the most common cause; check the recorder logs for details."
            )
        return process

    def _wait_and_resume(self, process: RecordProcess, topics: list[str]) -> None:
        """Wait for DDS discovery to complete, then leave the paused state.

        recording_start_delay_sec absorbs the lag between a camera driver
        (e.g. RealSense) starting its stream and publishing the first frame.
        It also applies when the discovery wait is disabled (timeout 0).
        """
        if self._discovery_timeout > 0:
            subscribed = process.wait_for_subscriptions(topics, self._discovery_timeout)
            missing = set(topics) - set(subscribed)
            if missing:
                logger.warning("DDS discovery timeout (%ds): unconnected topics %s", self._discovery_timeout, missing)

        if self._start_delay_sec > 0:
            logger.info("Delaying recording start by %.2f s", self._start_delay_sec)
            time.sleep(self._start_delay_sec)

        process.resume()

    def _detect_crash(self) -> None:
        """Turn a recording whose process has died into a failed one. Needs the lock."""
        if self._active is None or self._process is None:
            return
        returncode = self._process.process.poll()
        if returncode is None:
            return
        # The free space names the cause when the disk is full.
        error = f"Recorder process exited abnormally (exit code={returncode}){_disk_space_suffix(self._output_dir)}"
        logger.error("%s: %s", self._active.id, error)
        self._finish(self._active, time.time(), warnings=[], error=error)

    def _finish(
        self, active: ActiveRecording, ended_at: float, *, warnings: list[str], error: str | None
    ) -> FinishedRecording:
        # Closing the pty master while the process still runs causes EIO on its side.
        if self._process is not None:
            self._process.cleanup()
        self._process = None
        self._release_qos_file()
        self._last = FinishedRecording(
            id=active.id,
            started_at=active.started_at,
            ended_at=ended_at,
            messages=None,
            warnings=warnings,
            error=error,
        )
        self._active = None
        return self._last

    def _release_qos_file(self) -> None:
        if self._qos_file is not None:
            self._qos_file.cleanup()
            self._qos_file = None
