"""Vector Index service interface definitions."""


class VectorIndexServiceInterface:
    def upsert(self, collection, vector_id, vector, metadata=None):
        raise NotImplementedError

    def delete(self, collection, vector_id):
        raise NotImplementedError

    def search(self, collection, query_vector, top_k=10, filters=None):
        raise NotImplementedError

    def save_to_disk(self, filepath: str) -> None:
        """Serialize vectors and metadata to a file on disk.

        Args:
            filepath: Path to the output file
        """
        raise NotImplementedError

    def load_from_disk(self, filepath: str) -> None:
        """Deserialize and restore state from a file on disk.

        Args:
            filepath: Path to the input file
        """
        raise NotImplementedError
