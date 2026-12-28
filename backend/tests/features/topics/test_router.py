"""Tests for the topic monitoring API endpoints."""

from unittest.mock import AsyncMock, MagicMock, patch

import pytest
from fastapi.testclient import TestClient

from app.dependencies import set_monitor, set_recorder_client
from app.features.topics import (
    DiscoveredTopic,
    TopicInfo,
)
from app.infra.recorder import RecorderUnavailableError
from app.main import create_app


@pytest.fixture
def mock_client() -> AsyncMock:
    """Connection to the recorder service."""
    return AsyncMock()


@pytest.fixture
def mock_monitor() -> MagicMock:
    """Creates a mock TopicMonitor for testing."""
    monitor = MagicMock()
    monitor.get_topic_stats.return_value = [
        TopicInfo(
            name="/robot_slave/states",
            msg_type="sensor_msgs/msg/JointState",
            actual_hz=99.3,
            status="ok",
            message_count=5230,
            is_subscribed=True,
            baseline_hz=100.0,
            baseline_fixed=True,
            loss_rate=0.0,
            drop_count=0,
            continuity_score=1.0,
            qos_reliability="RELIABLE",
        ),
    ]
    monitor.get_discovered_topics.return_value = [
        DiscoveredTopic(
            name="/rosout",
            msg_type="rcl_interfaces/msg/Log",
            is_subscribed=False,
        ),
    ]
    monitor.update_subscriptions.return_value = ["/robot_slave/states"]
    monitor.wanted_topics = {"/robot_slave/states": None}
    return monitor


@pytest.fixture
def client(mock_client: AsyncMock, mock_monitor: MagicMock) -> TestClient:
    """Creates a test client wired up to the mock services."""
    app = create_app()
    set_recorder_client(mock_client)
    set_monitor(mock_monitor)
    return TestClient(app)


class TestListTopics:
    """Tests for GET /api/topics."""

    def test_list_topics(self, client: TestClient) -> None:
        response = client.get("/api/topics")
        assert response.status_code == 200
        data = response.json()
        assert "topics" in data
        assert "discovered_topics" in data
        assert len(data["topics"]) == 1
        assert data["topics"][0]["name"] == "/robot_slave/states"

    def test_list_topics_includes_discovered(self, client: TestClient) -> None:
        response = client.get("/api/topics")
        data = response.json()
        assert len(data["discovered_topics"]) == 1
        assert data["discovered_topics"][0]["name"] == "/rosout"


class TestLatestMessage:
    """Tests for GET /api/topics/message."""

    @pytest.mark.parametrize("message", [{"data": [1.0, 2.0]}, None])
    def test_get_latest_message(self, client: TestClient, message: dict[str, object] | None) -> None:
        """The absence of a message is a successful response rather than an error."""
        with patch("app.features.topics.router.read_message", return_value=message):
            response = client.get("/api/topics/message?topic=/robot_slave/states")
        assert response.status_code == 200
        assert response.json() == {"message": message}


class TestUpdateSubscriptions:
    """Tests for PUT /api/topics/subscriptions."""

    def test_update_subscriptions(self, client: TestClient, mock_client: AsyncMock) -> None:
        response = client.put("/api/topics/subscriptions", json={"topics": ["/robot_slave/states"]})
        assert response.status_code == 200
        assert response.json()["subscribed"] == ["/robot_slave/states"]
        mock_client.set_subscriptions.assert_awaited_once_with({"/robot_slave/states": None})

    def test_selection_is_kept_while_the_recorder_is_away(self, client: TestClient, mock_client: AsyncMock) -> None:
        mock_client.set_subscriptions.side_effect = RecorderUnavailableError("gone")
        response = client.put("/api/topics/subscriptions", json={"topics": ["/robot_slave/states"]})
        assert response.status_code == 200
