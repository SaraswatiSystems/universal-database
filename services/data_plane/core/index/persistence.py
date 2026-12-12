# Index Persistence Service
# Saves and loads index data to/from disk so indexes survive restarts.

import json
import os
import threading
from typing import Any, Dict, List, Optional
from pathlib import Path
from collections import defaultdict


class IndexPersistence:
    """Persists index metadata and data to disk.

    Indexes are saved as JSON files in the data directory.
    On restart, indexes are rebuilt from persisted data rather than
    requiring a full table scan.

    Args:
        data_dir: Directory for index files
    """

    INDEX_META_SUFFIX = '.idx.meta'
    INDEX_DATA_SUFFIX = '.idx.data'

    def __init__(self, data_dir: str = './data/indexes'):
        self._data_dir = Path(data_dir)
        self._data_dir.mkdir(parents=True, exist_ok=True)
        self._lock = threading.Lock()

    def save_index(self, table: str, index_name: str,
                   metadata: Dict[str, Any],
                   hash_data: Optional[Dict[Any, List[Dict]]] = None,
                   btree_data: Optional[List[tuple]] = None) -> None:
        """Save an index to disk.

        Args:
            table: Table name
            index_name: Index name
            metadata: Index metadata (keys, type, entry_count)
            hash_data: Hash index data (key_value -> [records])
            btree_data: B-tree index data (sorted list of (key, record))
        """
        with self._lock:
            prefix = f"{table}__{index_name}"
            meta_path = self._data_dir / f"{prefix}{self.INDEX_META_SUFFIX}"
            data_path = self._data_dir / f"{prefix}{self.INDEX_DATA_SUFFIX}"

            # Save metadata
            with open(meta_path, 'w') as f:
                json.dump(metadata, f, indent=2, default=str)

            # Save index data
            index_type = metadata.get('type', 'hash')
            if index_type == 'hash' and hash_data is not None:
                serializable = {}
                for key, records in hash_data.items():
                    str_key = json.dumps(key, default=str)
                    serializable[str_key] = records
                with open(data_path, 'w') as f:
                    json.dump({'type': 'hash', 'data': serializable}, f, default=str)

            elif index_type in ('btree', 'composite') and btree_data is not None:
                entries = []
                for key, record in btree_data:
                    entries.append({'key': key, 'record': record})
                with open(data_path, 'w') as f:
                    json.dump({'type': 'btree', 'data': entries}, f, default=str)

    def load_index(self, table: str, index_name: str
                   ) -> Optional[Dict[str, Any]]:
        """Load an index from disk.

        Args:
            table: Table name
            index_name: Index name

        Returns:
            Dict with 'metadata', 'hash_data' or 'btree_data', or None if not found
        """
        with self._lock:
            prefix = f"{table}__{index_name}"
            meta_path = self._data_dir / f"{prefix}{self.INDEX_META_SUFFIX}"
            data_path = self._data_dir / f"{prefix}{self.INDEX_DATA_SUFFIX}"

            if not meta_path.exists():
                return None

            with open(meta_path, 'r') as f:
                metadata = json.load(f)

            result = {'metadata': metadata}

            if data_path.exists():
                with open(data_path, 'r') as f:
                    raw = json.load(f)

                if raw['type'] == 'hash':
                    hash_data = defaultdict(list)
                    for str_key, records in raw['data'].items():
                        key = json.loads(str_key)
                        hash_data[key if not isinstance(key, list) else tuple(key)] = records
                    result['hash_data'] = hash_data

                elif raw['type'] == 'btree':
                    btree_data = []
                    for entry in raw['data']:
                        key = entry['key']
                        if isinstance(key, list):
                            key = tuple(key)
                        btree_data.append((key, entry['record']))
                    result['btree_data'] = btree_data

            return result

    def load_all_indexes(self, table: str) -> List[Dict[str, Any]]:
        """Load all indexes for a table.

        Args:
            table: Table name

        Returns:
            List of index data dicts
        """
        indexes = []
        prefix = f"{table}__"

        with self._lock:
            for meta_file in self._data_dir.glob(f"{prefix}*{self.INDEX_META_SUFFIX}"):
                index_name = meta_file.stem.replace(prefix, '').replace('.idx', '')
                # Release lock temporarily for nested call
                pass

        # Load outside lock to avoid deadlock
        for meta_file in self._data_dir.glob(f"{prefix}*{self.INDEX_META_SUFFIX}"):
            idx_name = meta_file.stem.replace(prefix, '').replace('.idx', '')
            data = self.load_index(table, idx_name)
            if data:
                data['index_name'] = idx_name
                indexes.append(data)

        return indexes

    def delete_index(self, table: str, index_name: str) -> bool:
        """Delete persisted index files.

        Args:
            table: Table name
            index_name: Index name

        Returns:
            True if files were deleted
        """
        with self._lock:
            prefix = f"{table}__{index_name}"
            meta_path = self._data_dir / f"{prefix}{self.INDEX_META_SUFFIX}"
            data_path = self._data_dir / f"{prefix}{self.INDEX_DATA_SUFFIX}"

            deleted = False
            if meta_path.exists():
                meta_path.unlink()
                deleted = True
            if data_path.exists():
                data_path.unlink()
                deleted = True

            return deleted

    def delete_all_indexes(self, table: str) -> int:
        """Delete all persisted indexes for a table.

        Args:
            table: Table name

        Returns:
            Number of indexes deleted
        """
        count = 0
        prefix = f"{table}__"

        with self._lock:
            for path in list(self._data_dir.glob(f"{prefix}*")):
                path.unlink()
                if path.suffix == '.meta' or path.name.endswith(self.INDEX_META_SUFFIX):
                    count += 1

        return count

    def list_persisted_indexes(self, table: Optional[str] = None) -> List[Dict[str, str]]:
        """List all persisted indexes.

        Args:
            table: Optional table filter

        Returns:
            List of {table, index_name} dicts
        """
        results = []
        pattern = f"{table}__*{self.INDEX_META_SUFFIX}" if table else f"*{self.INDEX_META_SUFFIX}"

        for meta_file in self._data_dir.glob(pattern):
            stem = meta_file.stem.replace('.idx', '')
            parts = stem.split('__', 1)
            if len(parts) == 2:
                results.append({'table': parts[0], 'index_name': parts[1]})

        return results
