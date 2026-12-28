# OpenLUTRA - ROS 2 recorder
# ROS2 (Humble / Jazzy) + FastAPI

# ROS 2 distro of the image: humble (Python 3.10) or jazzy (Python 3.12).
ARG ROS_DISTRO=humble
FROM ros:${ROS_DISTRO}-ros-base

ENV DEBIAN_FRONTEND=noninteractive

RUN apt-get update && apt-get install -y --no-install-recommends \
    python3-pip \
    python3-venv \
    curl \
    ros-${ROS_DISTRO}-rosbag2-storage-mcap \
    python3-colcon-common-extensions \
    ros-${ROS_DISTRO}-rosidl-default-generators \
    && rm -rf /var/lib/apt/lists/*

RUN curl -LsSf https://astral.sh/uv/install.sh | sh
ENV PATH="/root/.local/bin:$PATH"

# To subscribe to topics that use custom ROS2 message types (vendor-specific or
# user-defined), build the message package(s) into /ros2_ws here. The entrypoint
# sources /ros2_ws/install/setup.bash when present. See
# examples/custom_ros2_messages/ for a working pattern.

WORKDIR /app

# Copy dependency files first for better caching
COPY pyproject.toml uv.lock ./

# --system-site-packages exposes the system ROS 2 Python packages to the venv
RUN uv venv --system-site-packages && uv sync --no-dev --frozen

COPY recorder/ ./recorder/
COPY entrypoint.sh /entrypoint.sh

EXPOSE 8001

ENTRYPOINT ["/entrypoint.sh"]
CMD [".venv/bin/python", "-m", "recorder.main"]
