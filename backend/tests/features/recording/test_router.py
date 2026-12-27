"""Tests for the recording API endpoints."""

from datetime import datetime
from pathlib import Path
from unittest.mock import AsyncMock

import pytest
from fastapi.testclient import TestClient

from app.dependencies import set_recorder
from app.features.recording import RecordingResult, RecordingState, StartedRecording
from app.infra.recorder import AlreadyRecordingError, NotRecordingError, RecorderUnavailableError
from app.main import create_app

START = datetime(2026, 2, 5, 12, 0, 0)
OUTPUT = Path("/data/output/20260205_120000")


@pytest.fixture
def mock_recorder() -> AsyncMock:
    """RecordingService stub."""
    recorder = AsyncMock()
    recorder.start.return_value = StartedRecording(output_path=OUTPUT, start_time=START)
    recorder.stop.return_value = RecordingResult(
        start_time=START, end_time=datetime(2026, 2, 5, 12, 1, 0), output_path=OUTPUT
    )
    recorder.get_state.return_value = RecordingState(is_recording=False)
    return recorder


@pytest.fixture
def client(mock_recorder: AsyncMock) -> TestClient:
    app = create_app()
    set_recorder(mock_recorder)
    return TestClient(app)


class TestRecordingStatus:
    """Tests for GET /api/recording/status."""

    def test_status_not_recording(self, client: TestClient) -> None:
        response = client.get("/api/recording/status")
        assert response.status_code == 200
        assert response.json() == {"is_recording": False, "output_path": None, "start_time": None, "elapsed_sec": 0.0}

    def test_status_while_recording(self, client: TestClient, mock_recorder: AsyncMock) -> None:
        mock_recorder.get_state.return_value = RecordingState(
            is_recording=True, output_path=OUTPUT, start_time=START, elapsed_sec=30.5
        )
        assert client.get("/api/recording/status").json() == {
            "is_recording": True,
            "output_path": str(OUTPUT),
            "start_time": "2026-02-05T12:00:00",
            "elapsed_sec": 30.5,
        }

    def test_status_is_unknown_without_the_recorder(self, client: TestClient, mock_recorder: AsyncMock) -> None:
        """Must not look like "not recording": a recording may well be running."""
        mock_recorder.get_state.side_effect = RecorderUnavailableError("no answer")
        response = client.get("/api/recording/status")
        assert response.status_code == 503
        assert response.json()["detail"] == "no answer"


class TestStartRecording:
    """Tests for POST /api/recording/start."""

    def test_defaults(self, client: TestClient, mock_recorder: AsyncMock) -> None:
        response = client.post("/api/recording/start")
        assert response.status_code == 200
        assert response.json() == {"output_path": str(OUTPUT), "start_time": "2026-02-05T12:00:00"}
        mock_recorder.start.assert_awaited_once_with(topics=None, task_name=None, metadata=None)

    def test_with_details(self, client: TestClient, mock_recorder: AsyncMock) -> None:
        body = {"topics": ["/topic"], "task_name": "pick", "metadata": {"operator_id": "op001"}}
        assert client.post("/api/recording/start", json=body).status_code == 200
        mock_recorder.start.assert_awaited_once_with(**body)

    def test_already_recording(self, client: TestClient, mock_recorder: AsyncMock) -> None:
        mock_recorder.start.side_effect = AlreadyRecordingError("Already recording")
        response = client.post("/api/recording/start")
        assert response.status_code == 409
        assert "Already recording" in response.json()["detail"]


class TestStopRecording:
    """Tests for POST /api/recording/stop."""

    def test_success(self, client: TestClient) -> None:
        response = client.post("/api/recording/stop")
        assert response.status_code == 200
        assert response.json() == {
            "output_path": str(OUTPUT),
            "start_time": "2026-02-05T12:00:00",
            "end_time": "2026-02-05T12:01:00",
            "duration_sec": 60.0,
        }

    def test_not_recording(self, client: TestClient, mock_recorder: AsyncMock) -> None:
        mock_recorder.stop.side_effect = NotRecordingError("Not currently recording")
        response = client.post("/api/recording/stop")
        assert response.status_code == 409
        assert "Not currently recording" in response.json()["detail"]
