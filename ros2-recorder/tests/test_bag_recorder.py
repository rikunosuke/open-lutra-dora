"""Tests for BagRecorder."""

import errno
import signal
import subprocess
from pathlib import Path
from unittest.mock import MagicMock, patch

import pytest

from recorder.bag_recorder import BagRecorder, _disk_space_suffix, _free_disk_bytes
from recorder.command import ROS2CommandError
from recorder.models import AlreadyRecordingError, NotRecordingError, RecorderError
from recorder.settings import RecordingConfig, Settings


@pytest.fixture
def ros2() -> MagicMock:
    """ROS2Command whose recorder process keeps running."""
    ros2 = MagicMock()
    ros2.bag_record.return_value.process.poll.return_value = None
    ros2.bag_record.return_value.wait_for_subscriptions.return_value = ["/topic"]
    return ros2


@pytest.fixture
def record_process(ros2: MagicMock) -> MagicMock:
    process: MagicMock = ros2.bag_record.return_value
    return process


@pytest.fixture
def recorder(ros2: MagicMock, tmp_path: Path) -> BagRecorder:
    return BagRecorder(Settings(tmp_path, RecordingConfig()), ros2)


class TestStart:
    def test_starts_after_discovery(
        self, recorder: BagRecorder, ros2: MagicMock, record_process: MagicMock, tmp_path: Path
    ) -> None:
        active = recorder.start("rec", ["/topic"], {})

        ros2.bag_record.assert_called_once_with(output_path=tmp_path / "rec", topics=["/topic"], qos_args=[])
        assert [c[0] for c in record_process.method_calls][:2] == ["wait_for_subscriptions", "resume"]
        assert active.id == "rec"
        assert recorder.status() == (active, None)

    def test_undiscovered_topics_do_not_prevent_the_start(
        self, recorder: BagRecorder, record_process: MagicMock
    ) -> None:
        recorder.start("rec", ["/topic", "/missing"], {})
        record_process.resume.assert_called_once()

    @pytest.mark.parametrize(("timeout", "delay"), [(0, 0.0), (0, 1.5), (10, 1.5)])
    def test_waits_as_configured(
        self, ros2: MagicMock, record_process: MagicMock, tmp_path: Path, timeout: int, delay: float
    ) -> None:
        config = RecordingConfig(recording_discovery_timeout=timeout, recording_start_delay_sec=delay)
        with patch("recorder.bag_recorder.time.sleep") as sleep:
            BagRecorder(Settings(tmp_path, config), ros2).start("rec", ["/topic"], {})
        assert record_process.wait_for_subscriptions.call_count == (1 if timeout else 0)
        assert [c.args for c in sleep.call_args_list] == ([(delay,)] if delay else [])
        record_process.resume.assert_called_once()

    def test_only_one_recording_at_a_time(self, recorder: BagRecorder) -> None:
        recorder.start("rec", ["/topic"], {})
        with pytest.raises(AlreadyRecordingError):
            recorder.start("rec2", ["/topic"], {})

    def test_qos_file_exists_while_recording(self, recorder: BagRecorder, ros2: MagicMock) -> None:
        recorder.start("rec", ["/topic"], {"/topic": "reliable"})
        path = Path(ros2.bag_record.call_args.kwargs["qos_args"][1])
        assert path.exists()
        recorder.stop()
        assert not path.exists()

    def test_command_error(self, recorder: BagRecorder, ros2: MagicMock) -> None:
        ros2.bag_record.side_effect = ROS2CommandError("ros2 command not found")
        with pytest.raises(RecorderError, match="ros2 command not found"):
            recorder.start("rec", ["/topic"], {"/topic": "reliable"})
        assert recorder._qos_file is None
        assert recorder.status() == (None, None)

    def test_process_dies_during_startup(self, recorder: BagRecorder, record_process: MagicMock) -> None:
        record_process.process.poll.return_value = 1
        with (
            patch("recorder.bag_recorder._free_disk_bytes", return_value=100_000_000),
            pytest.raises(RecorderError, match=r"exited during startup \(exit code=1\).*free disk space: 0\.1 GB"),
        ):
            recorder.start("rec", ["/topic"], {})
        record_process.cleanup.assert_called_once()
        assert recorder.status() == (None, None)

    @pytest.mark.parametrize(
        ("error", "expected"),
        [
            (OSError(errno.ENOSPC, "No space left on device"), "Disk full: cannot create"),
            (OSError("Permission denied"), "Failed to create output directory"),
        ],
    )
    def test_output_directory_cannot_be_created(self, recorder: BagRecorder, error: OSError, expected: str) -> None:
        with patch.object(Path, "mkdir", side_effect=error), pytest.raises(RecorderError, match=expected):
            recorder.start("rec", ["/topic"], {})

    def test_full_disk_is_noticed_before_launching(self, recorder: BagRecorder, ros2: MagicMock) -> None:
        with (
            patch("recorder.bag_recorder._free_disk_bytes", return_value=0),
            pytest.raises(RecorderError, match="Disk full: no free disk space left"),
        ):
            recorder.start("rec", ["/topic"], {})
        ros2.bag_record.assert_not_called()


class TestStop:
    def test_waits_for_the_process(self, recorder: BagRecorder, record_process: MagicMock) -> None:
        active = recorder.start("rec", ["/topic"], {})
        finished = recorder.stop()

        record_process.process.send_signal.assert_called_once_with(signal.SIGINT)
        record_process.process.wait.assert_called_once_with(timeout=10)
        record_process.cleanup.assert_called_once()
        assert (finished.id, finished.started_at) == ("rec", active.started_at)
        assert finished.ended_at >= finished.started_at
        assert (finished.warnings, finished.error) == ([], None)
        assert recorder.status() == (None, finished)

    def test_a_process_that_hangs_is_killed_and_reported(
        self, recorder: BagRecorder, record_process: MagicMock
    ) -> None:
        record_process.process.wait.side_effect = [subprocess.TimeoutExpired("ros2", 10), None]
        recorder.start("rec", ["/topic"], {})
        assert "killed" in recorder.stop().warnings[0]
        record_process.process.kill.assert_called_once()

    def test_not_recording(self, recorder: BagRecorder) -> None:
        with pytest.raises(NotRecordingError):
            recorder.stop()


class TestCrash:
    def test_is_noticed_by_status(self, recorder: BagRecorder, record_process: MagicMock) -> None:
        recorder.start("rec", ["/topic"], {"/topic": "reliable"})
        record_process.process.poll.return_value = -9
        with patch("recorder.bag_recorder._free_disk_bytes", return_value=0):
            active, last = recorder.status()

        assert active is None
        assert last is not None
        assert last.error is not None
        assert "exit code=-9" in last.error
        assert "free disk space: 0.0 GB" in last.error
        record_process.cleanup.assert_called_once()
        assert recorder._qos_file is None

    def test_is_not_mistaken_for_a_stop_in_progress(self, recorder: BagRecorder, record_process: MagicMock) -> None:
        """While stopping, the process ends as intended."""
        recorder.start("rec", ["/topic"], {})

        def wait(timeout: int) -> None:
            record_process.process.poll.return_value = 0
            active, last = recorder.status()
            assert active is not None
            assert last is None

        record_process.process.wait.side_effect = wait
        assert recorder.stop().error is None

    def test_allows_the_next_recording(self, recorder: BagRecorder, record_process: MagicMock) -> None:
        recorder.start("rec", ["/topic"], {})
        record_process.process.poll.side_effect = [1, None, None]
        assert recorder.start("rec2", ["/topic"], {}).id == "rec2"


class TestDiskHelpers:
    def test_free_bytes(self, tmp_path: Path) -> None:
        assert (_free_disk_bytes(tmp_path) or 0) > 0
        assert _free_disk_bytes(tmp_path / "missing") is None

    def test_suffix(self, tmp_path: Path) -> None:
        with patch("recorder.bag_recorder._free_disk_bytes", return_value=300_000_000):
            assert _disk_space_suffix(tmp_path) == f" — free disk space: 0.3 GB at {tmp_path}"
        assert _disk_space_suffix(tmp_path / "missing") == ""
