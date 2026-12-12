"""Media API interface definitions (re-exported from media_service)."""

from services.data_plane.optional.media_api.media_service import (
    MediaError,
    MediaServiceInterface,
)

# Backwards-compatible alias for the old stub name.
MediaApiServiceInterface = MediaServiceInterface

__all__ = ['MediaServiceInterface', 'MediaApiServiceInterface', 'MediaError']
