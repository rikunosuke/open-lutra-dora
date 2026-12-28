"""FastAPI application entry point.

`create_app()` only wires routers and middleware, so tests and tooling
(OpenAPI export) can use it without a recorder service.
"""

from __future__ import annotations

import asyncio
import logging
from collections.abc import AsyncIterator
from contextlib import asynccontextmanager, suppress
from pathlib import Path

from fastapi import FastAPI
from fastapi.middleware.cors import CORSMiddleware

from app.dependencies import (
    register_exception_handlers,
    set_monitor,
    set_recorder,
    set_recorder_client,
)
from app.features.analysis.quality_analyzer import get_quality_analyzer
from app.features.analysis.router import router as analysis_router
from app.features.config.router import router as config_router
from app.features.jobs.router import router as jobs_router
from app.features.jobs.service import JobQueue, set_job_queue
from app.features.lerobot_export.router import router as lerobot_export_router
from app.features.media.router import router as media_router
from app.features.recording import RecordingService
from app.features.recording.router import router as recording_router
from app.features.recordings.router import router as recordings_router
from app.features.topics import TopicMonitorService
from app.features.topics.router import router as topics_router
from app.features.upload.router import router as upload_router
from app.features.validation import load_custom_validators
from app.features.validation.router import router as validation_router
from app.features.validation.service import get_validation_service
from app.infra.recorder import RecorderClient
from app.recorder_link import follow_recorder
from app.settings import Settings, get_settings
from app.shared.log_manager import LogManager, set_log_manager

# Logging configuration (updated in lifespan based on settings.debug)
logging.basicConfig(
    level=logging.INFO,
    format="%(asctime)s - %(name)s - %(levelname)s - %(message)s",
)
# Logs every request, i.e. every frame of a live view.
logging.getLogger("httpx").setLevel(logging.WARNING)
logging.getLogger("httpcore").setLevel(logging.WARNING)
logger = logging.getLogger(__name__)


@asynccontextmanager
async def lifespan(_app: FastAPI) -> AsyncIterator[None]:
    settings = get_settings()
    _configure_log_level(settings)
    logger.info("Starting OpenLUTRA")
    logger.info("Output directory: %s", settings.output_dir)
    logger.info("Default topics: %s", settings.default_topics)
    logger.info("Recorder: %s", settings.recorder_url)
    settings.output_dir.mkdir(parents=True, exist_ok=True)

    log_manager = LogManager(max_entries=settings.max_log_entries)
    set_log_manager(log_manager)
    # Failures do not abort startup.
    load_custom_validators()

    job_queue = JobQueue()
    set_job_queue(job_queue)
    await job_queue.start()

    async def analyze(recording: Path) -> None:
        """Queue quality analysis and then validation, which uses its report (the queue is FIFO)."""
        try:
            await get_quality_analyzer().schedule(recording)
            await get_validation_service().schedule(recording)
        except Exception as e:
            logger.exception("Failed to schedule the analysis of %s", recording)
            log_manager.add("warning", f"Failed to start the analysis: {e} -> {recording.name}")
            return
        log_manager.add("info", f"Quality analysis and validation queued -> {recording.name}")

    client = RecorderClient(settings.recorder_url)
    set_recorder_client(client)
    recording_service = RecordingService(settings, client, log_manager, analyze)
    set_recorder(recording_service)
    monitor = TopicMonitorService(
        subscribed_topics=settings.default_topics,
        log_manager=log_manager,
        gap_threshold_sec=settings.gap_threshold_sec,
        resolve_expected_hz=settings.recording.resolve_expected_hz,
        resolve_stamp=settings.resolve_stamp if settings.stamp_quality else None,
    )
    set_monitor(monitor)
    follower = asyncio.create_task(follow_recorder(client, monitor, recording_service, log_manager))

    yield

    # A recording in progress goes on and is picked up again after a restart.
    follower.cancel()
    with suppress(asyncio.CancelledError):
        await follower
    await client.close()
    await job_queue.shutdown()
    logger.info("Application shutdown complete")


def create_app() -> FastAPI:
    """Create and configure the FastAPI application."""
    app = FastAPI(
        title="OpenLUTRA",
        description="ROS2 topic recorder for teleoperation robots (ROS2-standard topics)",
        version="0.7.0",
        lifespan=lifespan,
    )

    app.add_middleware(
        CORSMiddleware,
        allow_origins=["http://localhost:5173", "http://localhost:3000"],
        allow_credentials=True,
        allow_methods=["*"],
        allow_headers=["*"],
    )

    register_exception_handlers(app)

    app.include_router(recording_router)
    app.include_router(recordings_router)
    app.include_router(topics_router)
    app.include_router(config_router)
    app.include_router(analysis_router)
    app.include_router(media_router)
    app.include_router(jobs_router)
    app.include_router(validation_router)
    app.include_router(lerobot_export_router)
    app.include_router(upload_router)

    return app


# Application instance for uvicorn
app = create_app()


# ---------------------------------------------------------------------------
# Private helpers
# ---------------------------------------------------------------------------


def _configure_log_level(settings: Settings) -> None:
    """Set log level to DEBUG when not running in production."""
    level = logging.DEBUG if settings.debug else logging.INFO
    logging.getLogger().setLevel(level)
    logger.info("Log level: %s", logging.getLevelName(level))
