# Storage Layer (compatibility wrapper)

from services.data_plane.core.storage.interface import StorageService as StorageEngine
from services.data_plane.core.storage.local import InProcessStorageService as InMemoryStorage
