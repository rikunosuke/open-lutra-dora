# ROS 2 Recorder

The service that connects OpenLUTRA to a ROS 2 robot. It records with `ros2 bag record`, observes topics with `rclpy`, and offers both to the backend over the [recorder API](../docs/domain/recorder_api.md). How the two parts work is described in the [architecture](../docs/ARCHITECTURE.md#ros-2-recorder).

It is started by `make up` and `make prod-up`; the ROS 2 distro is chosen as described in [ROS 2 Distro](../docs/SETUP.md#ros-2-distro-humble--jazzy).

## Configuration

| Variable | Default | Contents |
|---|---|---|
| `RECORDING_CONFIG` | _required_ | The same recording config as the backend's. Only `ros_domain_id`, `recording_discovery_timeout`, `recording_start_delay_sec`, and `monitor_qos_depth` are used |
| `OUTPUT_DIR` | _required_ | Directory shared with the backend |
| `HOST` / `PORT` | `127.0.0.1` / `8001` | Bind address. The API has no access control, so do not expose it to a network |

DDS settings such as `FASTRTPS_DEFAULT_PROFILES_FILE` belong to this container; they apply to `rclpy` and `ros2 bag record` alike.

## What lands where

| You change | What to do |
|---|---|
| `recorder/**` | `make restart` / `make prod-restart` (the source is mounted, without a reloader) |
| The settings listed above in `config/*.yaml` | `make restart` / `make prod-restart` |
| Dependencies, `Dockerfile`, or `entrypoint.sh` | `make build`, then restart as above |

Restarting ends a running recording, which is saved first.
