# Catalog Layer (compatibility wrapper)

from services.data_plane.core.catalog.interface import CatalogService as Catalog
from services.data_plane.core.catalog.local import InProcessCatalogService as InMemoryCatalog
