"""Entry point: runs the rclpy node on a background thread and serves the API."""

import logging
import os
import threading

import rclpy
import uvicorn
from rclpy.executors import SingleThreadedExecutor

from recorder.api import create_app
from recorder.bag_recorder import BagRecorder
from recorder.command import ROS2Command
from recorder.monitor import Monitor
from recorder.node import TopicMonitorNode
from recorder.settings import load_settings

_DISCOVERY_INTERVAL_SEC = 5.0


def main() -> None:
    logging.basicConfig(level=logging.INFO, format="%(asctime)s - %(name)s - %(levelname)s - %(message)s")
    settings = load_settings()

    # uvicorn handles the signals; rclpy's handlers would shut the node down first.
    rclpy.init(signal_handler_options=rclpy.signals.SignalHandlerOptions.NO)
    node = TopicMonitorNode(qos_depth=settings.config.monitor_qos_depth)
    monitor = Monitor(node)
    node.create_timer(_DISCOVERY_INTERVAL_SEC, monitor.discover)
    executor = SingleThreadedExecutor()
    executor.add_node(node)
    should_stop = threading.Event()

    def spin() -> None:
        while not should_stop.is_set():
            executor.spin_once(timeout_sec=0.01)

    thread = threading.Thread(target=spin, daemon=True, name="topic-monitor")
    thread.start()

    # An open event stream never ends by itself, so shutdown must not wait for it.
    uvicorn.run(
        create_app(BagRecorder(settings, ROS2Command()), monitor),
        host=os.environ.get("HOST", "127.0.0.1"),
        port=int(os.environ.get("PORT", "8001")),
        timeout_graceful_shutdown=1,
        access_log=False,
    )

    should_stop.set()
    thread.join(timeout=5.0)
    node.destroy_node()
    executor.shutdown()
    rclpy.shutdown()


if __name__ == "__main__":
    main()
