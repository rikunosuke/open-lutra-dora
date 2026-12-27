# Recorder API

> The contract between the backend and the service that talks to the robot. Read this before changing a recorder or adding one for another middleware.

The backend does not depend on the robot's middleware. It uses one recorder service at `RECORDER_URL`:

| Recorder | Robot |
|---|---|
| [ros2-recorder](../../ros2-recorder/README.md) | ROS 2 |
| [dora-recorder](../../dora-recorder/README.md) (`serve`) | dora |

- **Recordings are exchanged as files.** The recorder writes `<OUTPUT_DIR>/<id>/`, and the backend reads the same directory. Everything else goes over HTTP.
- **The recorder knows whether a recording is running.** The backend asks instead of remembering, so a recording continues while the backend restarts.
- **The recorder only reports observations.** Frequencies, losses, and warnings are computed in the backend (`backend/app/features/topics/`), the same way for every recorder.
- **There is no access control.** The recorder must be reachable by the backend only: the development stack does not publish its port, and production binds it to `127.0.0.1`.

## Endpoints

Errors are returned as `{"detail": "..."}`.

| Endpoint | Purpose |
|---|---|
| `GET /status` | [Status](#status) |
| `PUT /subscriptions` | Replaces the set of observed topics: `{"topics": {"<topic>": {"stamp": "<parameter>" or null}}}`. A non-null `stamp` requests the sensor time of each message; for dora it names the parameter that holds it |
| `POST /recordings` | Starts a recording: `{"id": "<directory name>", "topics": [...]}`. Returns `{"id", "started_at"}` once messages are being recorded. `409` already recording, `422` invalid request, `500` failed, `503` not connected to the robot |
| `POST /recordings/stop` | Returns the finished recording (as `last_recording` below) after its files are closed. `409` not recording |
| `GET /message?topic=...` | The topic's next message as an MCAP file that holds only this message. `204` if none arrives within a second, `404` if the topic is not observed |
| `GET /events` | [Events](#events) |

### Status

Times are Unix seconds.

```json
{
  "connected": true,
  "connection_error": null,
  "recording": { "id": "pick_20260101_120000", "started_at": 1767268800.0 },
  "last_recording": {
    "id": "pick_20260101_115900", "started_at": 1767268740.0, "ended_at": 1767268770.0,
    "messages": 4800, "warnings": [], "error": null
  }
}
```

`recording` and `last_recording` are `null` when there is none, and `messages` when the number is unknown. `warnings` lists what is known to be missing. `error` is set when the recording could not be saved completely. The backend recognizes a recording that ended without a stop request by its `last_recording`.

### Events

A server-sent event (unnamed `data:`) every 0.5 seconds. It holds the status plus:

| Field | Contents |
|---|---|
| `time` | The recorder's clock in seconds. It has no defined origin and restarts with the recorder, so only differences are meaningful |
| `topics` | `[{"name", "type", "qos", "error"}]`: every topic of the robot. `type` is `null` if the middleware has no message types; the backend then determines it from a message. `error` says why the topic cannot be observed |
| `messages` | `{"<topic>": [[arrival, stamp], ...]}`: each message observed since the previous event. `arrival` is on the clock of `time`; `stamp` is the sensor time in nanoseconds, or `null` |
