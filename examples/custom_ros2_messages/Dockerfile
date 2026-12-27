# OpenLUTRA - ROS 2 recorder with custom message types built in
#
# Adds the bundled `example_robot_msgs` package to the recorder image. For your
# own project, replace `example_robot_msgs` with the path and name of your
# package. See README.md in this directory for the full walkthrough.

# The image built by `make build` (its tag is your TARGET_ROS_DISTRO).
ARG RECORDER_IMAGE=open-lutra-ros2-recorder:humble
FROM ${RECORDER_IMAGE}

# List multiple packages space-separated after `--packages-select`.
COPY example_robot_msgs/ /ros2_ws/src/example_robot_msgs/
RUN /bin/bash -c "\
    source /opt/ros/${ROS_DISTRO}/setup.bash && \
    cd /ros2_ws && \
    colcon build --packages-select example_robot_msgs --cmake-args -DCMAKE_BUILD_TYPE=Release \
    "
