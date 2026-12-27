"""dora node: replays the arm named by ARM from joint_replay.json at 100Hz."""

import json
import os
import time
from pathlib import Path

import pyarrow as pa
from dora import Node
from ticks import ticks

JOINT_HZ = 100
REPLAY_PATH = Path(__file__).parent.parent / "joint_replay.json"


def main() -> None:
    arm = os.environ["ARM"]
    replay = json.loads(REPLAY_PATH.read_text())[arm]
    node = Node()
    for tick in ticks(JOINT_HZ):
        i = tick % len(replay["positions"])
        parameters = {"stamp_ns": time.time_ns()}
        node.send_output("state", pa.array(replay["positions"][i]), parameters)
        if arm == "slave_arm_left":
            node.send_output("gripper", pa.array([replay["gripper"][i]]), parameters)
            node.send_output("pose", pa.array([{axis: replay[f"pose_{axis}"][i] for axis in "xyz"}]), parameters)
        else:
            node.send_output("hand", pa.array([replay["hand"][i]]), parameters)


if __name__ == "__main__":
    main()
