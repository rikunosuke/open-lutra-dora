"""dora node: loops the sample JPEGs of the camera named by CAMERA at 30Hz."""

import os
import time
from pathlib import Path

import numpy as np
import pyarrow as pa
from dora import Node
from ticks import ticks

CAMERA_HZ = 30
FRAMES_DIR = Path(__file__).parent.parent / "frames"


def main() -> None:
    paths = sorted((FRAMES_DIR / os.environ["CAMERA"]).glob("*.jpg"))
    frames = [pa.array(np.fromfile(path, np.uint8)) for path in paths]
    node = Node()
    for tick in ticks(CAMERA_HZ):
        node.send_output("image", frames[tick % len(frames)], {"encoding": "jpeg", "stamp_ns": time.time_ns()})


if __name__ == "__main__":
    main()
