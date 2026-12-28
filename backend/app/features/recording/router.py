"""Recording API endpoints."""

from fastapi import APIRouter, status

from app.dependencies import RecorderDep
from app.features.recording.schemas import (
    RecordingStartRequest,
    RecordingStartResponse,
    RecordingStatus,
    RecordingStopResponse,
)

router = APIRouter(prefix="/api/recording", tags=["recording"])


@router.post(
    "/start",
    response_model=RecordingStartResponse,
    status_code=status.HTTP_200_OK,
    operation_id="startRecording",
    responses={
        409: {"description": "Already recording"},
        500: {"description": "Failed to start recording"},
        503: {"description": "The recorder is not available"},
    },
)
async def start_recording(
    recorder: RecorderDep,
    request: RecordingStartRequest = RecordingStartRequest(),
) -> RecordingStartResponse:
    """Start recording robot topics."""
    started = await recorder.start(topics=request.topics, task_name=request.task_name, metadata=request.metadata)
    return RecordingStartResponse(
        output_path=str(started.output_path),
        start_time=started.start_time,
    )


@router.post(
    "/stop",
    response_model=RecordingStopResponse,
    status_code=status.HTTP_200_OK,
    operation_id="stopRecording",
    responses={
        409: {"description": "Not currently recording"},
        503: {"description": "The recorder is not available"},
    },
)
async def stop_recording(recorder: RecorderDep) -> RecordingStopResponse:
    """Stop the recording and kick off quality analysis in the background."""
    result = await recorder.stop()
    return RecordingStopResponse(
        output_path=str(result.output_path),
        start_time=result.start_time,
        end_time=result.end_time,
        duration_sec=(result.end_time - result.start_time).total_seconds(),
    )


@router.get(
    "/status",
    response_model=RecordingStatus,
    status_code=status.HTTP_200_OK,
    operation_id="getRecordingStatus",
    responses={
        503: {"description": "The recorder is not available, so the status is unknown"},
    },
)
async def get_recording_status(recorder: RecorderDep) -> RecordingStatus:
    """Return the current recording status."""
    state = await recorder.get_state()

    return RecordingStatus(
        is_recording=state.is_recording,
        output_path=str(state.output_path) if state.output_path else None,
        start_time=state.start_time,
        elapsed_sec=state.elapsed_sec,
    )
