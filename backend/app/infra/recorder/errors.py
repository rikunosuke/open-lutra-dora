"""Errors of the recorder service."""


class RecorderError(Exception):
    """The recorder could not do what was requested."""


class AlreadyRecordingError(RecorderError):
    """Raised when start is called while a recording is already in progress."""


class NotRecordingError(RecorderError):
    """Raised when stop is called while no recording is in progress."""


class RecorderUnavailableError(RecorderError):
    """The recorder service does not answer, or is not connected to the robot."""
