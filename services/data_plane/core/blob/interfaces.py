"""Blob Service interface definitions."""

from typing import Any, Dict, List, Optional


class BlobServiceInterface:
    def put(self, blob_id, data, metadata=None):
        raise NotImplementedError

    def get(self, blob_id, byte_range=None):
        raise NotImplementedError

    def delete(self, blob_id):
        raise NotImplementedError

    def stat(self, blob_id):
        raise NotImplementedError

    def deduplicate(self, blob_id: str) -> Dict:
        """Check if blob content already exists, return dedup info.

        Args:
            blob_id: Blob identifier to check for duplicates

        Returns:
            Dict with deduplication info including whether duplicates exist,
            the content hash, and list of blob_ids sharing the same content.
        """
        raise NotImplementedError

    def gc(self, dry_run: bool = True) -> Dict:
        """Garbage collect orphaned chunks.

        Args:
            dry_run: If True, only report what would be cleaned without
                     actually deleting. If False, perform the cleanup.

        Returns:
            Dict with gc stats: orphaned_chunks, bytes_freed, dry_run
        """
        raise NotImplementedError

    def get_dedup_stats(self) -> Dict:
        """Get deduplication statistics.

        Returns:
            Dict with dedup metrics: total_blobs, unique_content,
            bytes_saved, dedup_ratio, etc.
        """
        raise NotImplementedError

    def set_compression(self, algorithm: str) -> None:
        """Set the compression algorithm for blob chunks.

        Args:
            algorithm: Compression algorithm. Supported: 'none', 'zlib', 'gzip'.
        """
        raise NotImplementedError

    def set_tier(self, blob_id: str, tier: str) -> bool:
        """Set the storage tier for a blob.

        Args:
            blob_id: Blob identifier.
            tier: Storage tier. Supported: 'hot', 'warm', 'cold', 'archive'.

        Returns:
            True if tier was set, False if blob not found.
        """
        raise NotImplementedError

    def get_tier(self, blob_id: str) -> Optional[str]:
        """Get the storage tier for a blob.

        Args:
            blob_id: Blob identifier.

        Returns:
            Current tier string, or None if blob not found.
        """
        raise NotImplementedError

    def auto_tier(self, blob_id: str) -> Dict[str, Any]:
        """Automatically tier a blob based on access frequency.

        Moves blobs to colder tiers based on how frequently they are
        accessed.

        Args:
            blob_id: Blob identifier.

        Returns:
            Dict with tiering result: blob_id, old_tier, new_tier, access_count.
        """
        raise NotImplementedError

    def get_tier_stats(self) -> Dict[str, Any]:
        """Get statistics about blob storage tiers.

        Returns:
            Dict with per-tier counts, sizes, and access statistics.
        """
        raise NotImplementedError
