# dora Recorder

Records the outputs of a running [dora](https://dora-rs.ai/) dataflow to MCAP, without changing the robot's YAML or stopping the robot.

It runs as the [recorder service](../docs/domain/recorder_api.md) behind the web UI ([setup](../docs/domain/dora.md#setup)), or as a command-line tool.

**Status: experimental.** Tested with dora 1.2.0 on Docker Desktop only, not on Linux hardware.

## Robot setup

1. Use dora 1.2.0, the version the recorder is built with.
2. Set `DORA_ZENOH_CONFIG_OVERLAY` to the path of [robot/zenoh-overlay.json5](robot/zenoh-overlay.json5) before starting dora. With the default settings, small messages can be lost under load. The recorder cannot fix this from its side.
3. Start the robot with a coordinator:

   ```bash
   dora up
   dora start dataflow.yml --name robot
   ```

## Service

`dora-recorder serve` stays connected to the dataflow and receives every topic, so that the web UI can show live quality and start recordings immediately. It connects again after the dataflow has been restarted.

When the dataflow ends, the process replaces itself (`exec`): the shared memory of the robot's nodes stays mapped until the receiving process ends, and would otherwise pile up on the robot with every restart.

Options are listed by `dora-recorder serve --help`. In OpenLUTRA they are set by `docker-compose.dora.yml`.

## Command line

Recordings made this way appear in the web UI when they are placed in the backend's output directory.

```bash
make build-dora-recorder

# The recorder must share the network and IPC namespaces of the dora daemon.
# When dora runs in a container, use `container:<name>` instead of `host` for both.
alias dora-recorder='docker run --rm -it --network host --ipc host \
  -v "$PWD/output:/data/output" open-lutra-dora-recorder:latest'

dora-recorder topics
dora-recorder record --output /data/output/my_recording                       # every topic
dora-recorder record --output /data/output/my_recording2 --topic arm/state    # selected topics
```

Stop with Ctrl+C (SIGINT) or SIGTERM. The command returns after the MCAP is closed, which takes about a second. Recording also ends when the dataflow does. Only one recorder can run per robot, including the service.

| Exit code | Meaning |
|---|---|
| 0 | No loss was detected |
| 1 | Recording did not start, or could not be written to disk |
| 3 | The recording was saved but is incomplete; the reasons are printed and stored in `dora-end` |

Messages wait in memory while the disk is slow. Beyond `--buffer-mb` (default: 256), new messages are discarded and counted, so that the recorder does not use up the robot's memory. The recorder cannot detect messages that were lost before they reached it; that is what the robot setup above prevents.

## How it joins

| Robot started with | What the recorder does |
|---|---|
| `dora up` + `dora start` | Adds a dynamic node named `lutra-recorder-auto-<dataflow id>` to the running dataflow. The node stays for the next recording, is replaced when the topic selection changes, and is added again after a dataflow restart |
| `dora run` | A running dataflow cannot be changed, so the recorder joins as `lutra-recorder`, which the robot's YAML must declare |

For `dora run`, add the output of this command to the end of the `nodes:` list in the robot's YAML. It is indented by two spaces; adjust that if the other list items are not:

```bash
dora-recorder declare --topic arm/state --topic cam/image
```

If `dora up` is already running on the same machine, dora refuses to start such a dataflow because the port for dynamic nodes is taken. Run `dora down` first, or set `DORA_DAEMON_LOCAL_LISTEN_PORT` to the same free port for both `dora run` and the recorder.

Topics are named `<node>/<output>`. The recorder and all recorded nodes must be on the same dora daemon.

## Recording contents

| Item | Contents |
|---|---|
| Channel `<node>/<output>` | The message as an Arrow IPC stream (`arrow-ipc`); empty for a message without data |
| Channel `_dora/metadata/<node>/<output>` | dora's metadata of the message with the same `sequence`: exact send time (`hlc`) and typed parameters (`p`) |
| `publish_time` / `log_time` | Time the message was sent / received |
| Attachment `dataflow.yml` | The robot's dataflow, with secrets removed as described below |
| Metadata `dora` / `dora-end` | Dataflow id and inputs / why the recording ended, and what is known to be missing |
| `metadata.yaml` | Summary for the recordings list |

If the recorder is killed, the data up to about a second earlier remains readable, but `metadata.yaml` is missing.

### Secrets

Recordings are uploaded and shared, so every `env` value (and module `params` value) in `dataflow.yml` is replaced with `<redacted>`; the names are kept. The `args` of nodes inside a module that has `params` are replaced as a whole, because dora inserts the `params` values into them. Other fields, such as the `args` of other nodes, `build`, and `git` URLs, are stored unchanged: **pass credentials through `env` only.**
