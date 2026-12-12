"""
Corpus Store - Phase 25 (AI/LLM layer)

Persists chunks and their embeddings, so ingesting a corpus is a one-time cost.

Embedding is the expensive step in retrieval — on CPU it dominates everything
else by orders of magnitude. Rebuilding an index from stored vectors costs no
model calls at all, which turns a multi-minute startup into a fast one.

The store also records which model produced the vectors. Embeddings from
different models are not comparable, so silently mixing them yields a corpus that
returns confident nonsense. Loading refuses a mismatch rather than degrading.
"""

from dataclasses import dataclass
from typing import Any, Dict, Iterable, Iterator, List, Optional


@dataclass
class CorpusRecord:
    """One stored chunk: its text, its vector, and where it came from."""

    doc_id: str
    text: str
    vector: List[float]
    metadata: Dict[str, Any]


class CorpusMismatch(RuntimeError):
    """Raised when stored vectors cannot be used with the current embedder."""


class CorpusStore:
    """Durable chunk + embedding storage on a DatabaseEngine.

    Args:
        engine: A `DatabaseEngine`. Use `storage_type="file"` for durability —
            `memory` defeats the purpose, and `lsm`/`btree` do not survive a
            crash in the current implementation.
        table: Table name for chunks.
        meta_table: Table recording the embedding model and dimension.
    """

    def __init__(self, engine: Any, table: str = "ai_chunks", meta_table: str = "ai_corpus_meta"):
        self._db = engine
        self._table = table
        self._meta_table = meta_table
        self._ensure_tables()

    def _ensure_tables(self) -> None:
        existing = set(self._db.list_tables())
        if self._table not in existing:
            self._db.create_table(self._table, {
                "doc_id": str,
                "text": str,
                "vector": list,
                "metadata": dict,
            })
            # doc_id lookups are the hot path for updates and deletes; without an
            # index every one of them is a full scan.
            try:
                self._db.create_index(self._table, f"ix_{self._table}_doc", ["doc_id"])
            except Exception:  # noqa: BLE001 - an index is an optimisation, not a requirement
                pass
        if self._meta_table not in existing:
            self._db.create_table(self._meta_table, {"key": str, "value": str})

    # -------------------------------------------------------------- provenance

    def set_model(self, model: str, dimension: int) -> None:
        """Record which embedder produced this corpus."""
        self._put_meta("embedding_model", model)
        self._put_meta("dimension", str(dimension))

    def model(self) -> Optional[str]:
        return self._get_meta("embedding_model")

    def dimension(self) -> Optional[int]:
        raw = self._get_meta("dimension")
        return int(raw) if raw is not None else None

    def _put_meta(self, key: str, value: str) -> None:
        self._db.delete(self._meta_table, lambda r: r.get("key") == key)
        self._db.insert(self._meta_table, {"key": key, "value": value})

    def _get_meta(self, key: str) -> Optional[str]:
        rows = self._db.select(self._meta_table, lambda r: r.get("key") == key)
        return rows[0]["value"] if rows else None

    # ------------------------------------------------------------------ writing

    def put(
        self,
        doc_id: str,
        text: str,
        vector: List[float],
        metadata: Optional[Dict[str, Any]] = None,
    ) -> None:
        """Insert or replace one chunk, atomically.

        Delete-then-insert runs inside one transaction when the engine supports
        it, so a failed insert cannot leave the chunk missing.
        """
        row = {
            "doc_id": doc_id,
            "text": text,
            "vector": list(vector),
            "metadata": dict(metadata) if metadata else {},
        }
        begin = getattr(self._db, "begin_transaction", None)
        if begin is None:
            self.delete(doc_id)
            self._db.insert(self._table, row)
            return
        txn = begin()
        try:
            self._db.delete(self._table, lambda r: r.get("doc_id") == doc_id, txn_id=txn)
            self._db.insert(self._table, row, txn_id=txn)
        except BaseException:
            self._db.rollback_transaction(txn)
            raise
        self._db.commit_transaction(txn)

    def put_many(self, records: Iterable[CorpusRecord]) -> int:
        count = 0
        for record in records:
            self.put(record.doc_id, record.text, record.vector, record.metadata)
            count += 1
        return count

    def delete(self, doc_id: str) -> int:
        return self._db.delete(self._table, lambda r: r.get("doc_id") == doc_id)

    def clear(self) -> None:
        self._db.delete(self._table, lambda r: True)

    # ------------------------------------------------------------------ reading

    def get(self, doc_id: str) -> Optional[CorpusRecord]:
        rows = self._db.select(self._table, lambda r: r.get("doc_id") == doc_id)
        if not rows:
            return None
        return self._to_record(rows[0])

    def all(self) -> Iterator[CorpusRecord]:
        for row in self._db.select(self._table):
            yield self._to_record(row)

    def count(self) -> int:
        return len(self._db.select(self._table))

    @staticmethod
    def _to_record(row: Dict[str, Any]) -> CorpusRecord:
        return CorpusRecord(
            doc_id=row["doc_id"],
            text=row.get("text", ""),
            vector=list(row.get("vector") or []),
            metadata=dict(row.get("metadata") or {}),
        )

    # ------------------------------------------------------------- integration

    def save_from(self, retriever: Any, model: str = "", dimension: int = 0) -> int:
        """Persist everything a retriever currently holds."""
        records = [
            CorpusRecord(doc_id=doc_id, text=text,
                         vector=retriever.vector_for(doc_id) or [],
                         metadata=retriever.metadata_for(doc_id))
            for doc_id, text in retriever.documents()
        ]
        written = self.put_many(records)
        if model:
            self.set_model(model, dimension or (len(records[0].vector) if records else 0))
        return written

    def load_into(self, retriever: Any, expect_dimension: Optional[int] = None) -> int:
        """Rebuild a retriever from stored vectors, embedding nothing.

        Raises `CorpusMismatch` if the stored vectors have a different width than
        the caller expects — that means a different embedding model, and mixing
        them produces a corpus that ranks nonsense confidently.
        """
        stored_dimension = self.dimension()
        if expect_dimension and stored_dimension and stored_dimension != expect_dimension:
            raise CorpusMismatch(
                f"corpus was built with {stored_dimension}-dimensional vectors "
                f"(model {self.model()!r}) but the current embedder produces "
                f"{expect_dimension}. Re-ingest, or point at the original model."
            )

        loaded = 0
        for record in self.all():
            if expect_dimension and len(record.vector) != expect_dimension:
                raise CorpusMismatch(
                    f"chunk {record.doc_id!r} has a {len(record.vector)}-dimensional "
                    f"vector, expected {expect_dimension}"
                )
            retriever.add(record.doc_id, record.text, record.metadata, vector=record.vector)
            loaded += 1
        return loaded
