# Custom ROS2 Message Types

This example shows how to record topics that use **custom ROS2 message types** (vendor-specific message packages or user-defined `.msg` files) with OpenLUTRA.

> Licensed under [BSD Zero Clause License (0BSD)](../LICENSE). Copy and adapt freely.

## Files in this directory

| File / directory | Purpose |
|---|---|
| [`README.md`](./README.md) | This walkthrough. |
| [`Dockerfile`](./Dockerfile) | Adds a custom message package to OpenLUTRA's ROS 2 recorder image. Buildable as-is. |
| [`example_robot_msgs/`](./example_robot_msgs/) | Minimal ROS2 message package illustrating the two nested-`JointState` patterns OpenLUTRA detects. |

## Why this is needed

OpenLUTRA's runtime detection of images and joint states is **structure-based** — it inspects the decoded message for `format` + `data` fields (image) or `position` / nested `joint_state.position` (joint state). It does **not** depend on the ROS2 type name.

However, before that ROS2 must be able to **subscribe** to the topic. That requires the message package's generated Python bindings to be on `PYTHONPATH` inside the recorder container. The backend needs nothing, because recordings contain the message definitions. For built-in types (`sensor_msgs/msg/Image`, `sensor_msgs/msg/JointState`, etc.) this is already provided by the base ROS image. For custom types you have to build the package yourself.

## How OpenLUTRA picks up custom messages

The [recorder's entrypoint](../../ros2-recorder/entrypoint.sh) runs:

```bash
source /opt/ros/$ROS_DISTRO/setup.bash
[ -f /ros2_ws/install/setup.bash ] && source /ros2_ws/install/setup.bash
```

If you build any ROS2 packages into `/ros2_ws/install/` at image-build time, the entrypoint automatically picks them up. That's the integration point.

## The bundled `example_robot_msgs` package

```
example_robot_msgs/
├── package.xml         # ROS2 ament/CMake manifest, declares rosidl_default_generators
├── CMakeLists.txt      # Generates Python/C++ bindings from the two .msg files
└── msg/
    ├── ArmState.msg    # Nested pattern:    JointState wrapped in a larger message
    └── BodyState.msg   # Composite pattern: two JointState groups bundled on one topic
```

`ArmState.msg`:

```
std_msgs/Header header
sensor_msgs/JointState joint_state
```

OpenLUTRA reads this via `extract_joint_positions()` in `backend/app/infra/mcap/messages.py`: when `decoded.position` is absent, it walks `decoded.joint_state.position`.

`BodyState.msg`:

```
std_msgs/Header header
sensor_msgs/JointState joint_state
sensor_msgs/JointState neck_joint_state
```

OpenLUTRA concatenates `joint_state.position` and `neck_joint_state.position` in declaration order — useful when a single topic publishes coordinated joint groups (e.g. arm + neck).

You do not need to register any code in OpenLUTRA — as long as the structure exposes `position` (directly or under `joint_state`), it just works.

## Try it (uses the bundled package as-is)

The sample [`Dockerfile`](./Dockerfile) builds `example_robot_msgs` into the image. From the project root:

```bash
make build   # builds the recorder image it is based on
docker build -t open-lutra-ros2-recorder:custom-msgs examples/custom_ros2_messages
```

A recorder started from this image can subscribe to topics that publish `example_robot_msgs/msg/ArmState` or `example_robot_msgs/msg/BodyState`.

## Adapt it for your own message package

1. **Drop your package next to OpenLUTRA.** It must be a valid ROS2 ament/CMake package that uses `rosidl_default_generators`. The simplest path is to place it alongside `example_robot_msgs/` in this directory.

2. **Change the two build lines** of the sample `Dockerfile`:

   ```dockerfile
   COPY your_robot_msgs/ /ros2_ws/src/your_robot_msgs/
   RUN /bin/bash -c "\
       source /opt/ros/${ROS_DISTRO}/setup.bash && \
       cd /ros2_ws && \
       colcon build --packages-select your_robot_msgs --cmake-args -DCMAKE_BUILD_TYPE=Release \
       "
   ```

   Replace `your_robot_msgs` with your package name. If you have multiple packages, pass them all to `--packages-select` (space-separated) and add a matching `COPY` for each.

3. **Build it under the name that Compose starts, then start:**

   ```bash
   make build
   docker build -t open-lutra-ros2-recorder:humble examples/custom_ros2_messages
   make up   # or make prod-up
   ```

   `make build` replaces this image with the plain one, so repeat the second command after it. With `TARGET_ROS_DISTRO=jazzy`, use the tag `jazzy` and add `--build-arg RECORDER_IMAGE=open-lutra-ros2-recorder:jazzy`.
