#!/bin/bash
# Sets up the ROS 2 environment for the command.
set -e
source "/opt/ros/${ROS_DISTRO}/setup.bash"
# Source the custom-message workspace when it exists (see examples/custom_ros2_messages/)
[ -f /ros2_ws/install/setup.bash ] && source /ros2_ws/install/setup.bash
if [ -f "${RECORDING_CONFIG:-}" ]; then
  export ROS_DOMAIN_ID=$(python3 -c "import yaml; print((yaml.safe_load(open('${RECORDING_CONFIG}')) or {}).get('ros_domain_id', 0))")
fi
exec "$@"
