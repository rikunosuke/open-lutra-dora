# dora Recordings

> How to use OpenLUTRA with a [dora](https://dora-rs.ai/) robot (experimental), and how its recordings are read. For how they are made, see the [dora recorder](../../dora-recorder/README.md).

## Try it with the simulator

```bash
make up-dora   # instead of `make up`; stop with `make down`
```

This starts the development stack with a [simulated dora robot](../../simulator/README.md#dora-simulator) and `config/dora_simulator.yaml`. It also works on Docker Desktop, because the robot runs in a container too. After changing the recorder or the simulator, run `make build-dora`.

## Setup

1. Prepare the robot as described in the [dora recorder's README](../../dora-recorder/README.md#robot-setup). The robot's dora daemon must run on the same machine as OpenLUTRA, directly on the host.
2. Write a recording config (use `config/dora_simulator.yaml` as the template) with a [`dora:` section](#configuration), and select it with `RECORDING_CONFIG`.
3. Set `RECORDER=dora` in `.env`, then run:

   ```bash
   make build build-dora-recorder
   make prod-up
   ```

The robot can be started before or after OpenLUTRA, and restarted at any time. When the dataflow ends, a running recording is saved and analyzed.

## Reading

dora messages are Arrow arrays plus free-form parameters. They have no message types, and the recorder stores them unchanged. Their meaning is decided when a recording is read, so a wrong or missing setting never damages a recording: fix the config, then run the quality analysis again and delete the outdated preview files (results are cached in the recording directory).

`backend/app/infra/mcap/dora.py` gives each message the shape of the matching ROS 2 message, so quality analysis, timeline, validation, preview, and LeRobot export work as for ROS 2 recordings.

## Configuration

The `dora:` section of the [recording config](../SETUP.md) states what the data does not say about itself. Topics are named `<node>/<output>`; topics that need no settings can be left out.

```yaml
dora:
  topics:
    cam_head/image: { stamp: stamp_ns }
    arm/state: { kind: joint, stamp: stamp_ns, joint_names: [shoulder, elbow, wrist] }
```

| Key | Meaning | Default |
|---|---|---|
| `kind` | `image`, `joint`, or `value` | Detected as below |
| `stamp` | Parameter that holds the sensor time, as integer nanoseconds since the Unix epoch or as a dora datetime | The send time is used |
| `joint_names` | Names for joint positions sent as a plain array | `joint1`, `joint2`, ... |

Names in other sections (`default_topics`, `validators`, `expected_hz_patterns`, `lerobot_export`) also use `<node>/<output>`, without a leading slash.

## Message shapes

| Data | Read as | Fields |
|---|---|---|
| `uint8` array with an `encoding` parameter | image | `jpeg` / `png` / `webp`: `format`, `data`. Others: `encoding`, `width`, `height`, `data` |
| One struct | joint if it has `position`, otherwise value | The struct's own fields; nested structs work as paths, e.g. `pose.position` |
| Plain array with `kind: joint` | joint | `position`, `name` |
| Anything else | value | `data`: a single value, or a list |

These are the names to use in the [`lerobot_export` section](lerobot_export.md), for example `type: list, field: position` for joints and `type: number, field: data` for a single value.

## Limitations

- The live image display and the video preview need JPEG images, as with ROS 2. Uncompressed images can be exported to LeRobot but not displayed.
- Without `stamp`, delays between the sensor and sending are not visible, and the quality report shows `log_time` as the timestamp source.
