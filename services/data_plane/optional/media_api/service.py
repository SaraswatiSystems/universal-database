"""Media API service entry point (re-exports the implementation)."""

from services.data_plane.optional.media_api.media_service import (
    MediaAPIService,
    MediaError,
)

__all__ = ['MediaAPIService', 'MediaError']
