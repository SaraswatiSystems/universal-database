"""
Graph Store - Phase 25 (AI/LLM layer)

Persists a knowledge graph, so a structural map is built once and queried many
times.

Parsing a codebase is cheap compared to embedding it, but it is not free — and a
service answering "what calls this?" should not re-read every file on every
request. Entities and relations are ordinary rows, so they also become queryable
by anything else that speaks to the database.

Stored graphs carry the name of the corpus they describe, so several codebases
can share one database without their call graphs bleeding into each other.
"""

from typing import Any, Dict, Iterator, List, Optional

from .knowledge_graph import Entity, KnowledgeGraph, Relation


ENTITIES = "graph_entities"
RELATIONS = "graph_relations"


class GraphStore:
    """Durable storage for a `KnowledgeGraph`.

    Args:
        engine: A `DatabaseEngine`. Use `storage_type="file"` for durability.
        corpus: Name of the codebase this graph describes, so several can
            coexist in one database.
    """

    def __init__(self, engine: Any, corpus: str = "default"):
        self._db = engine
        self._corpus = corpus
        self._ensure_tables()

    def _ensure_tables(self) -> None:
        existing = set(self._db.list_tables())
        if ENTITIES not in existing:
            self._db.create_table(ENTITIES, {
                "corpus": str, "id": str, "kind": str, "name": str,
                "qualname": str, "path": str, "line": int, "end_line": int,
                "signature": str, "docstring": str,
            })
            for index, keys in (("ix_ge_corpus", ["corpus"]), ("ix_ge_name", ["name"])):
                try:
                    self._db.create_index(ENTITIES, index, keys)
                except Exception:  # noqa: BLE001 - an index is an optimisation
                    pass
        if RELATIONS not in existing:
            self._db.create_table(RELATIONS, {
                "corpus": str, "source": str, "target": str, "kind": str,
                "line": int, "resolved": bool,
            })
            for index, keys in (("ix_gr_corpus", ["corpus"]), ("ix_gr_source", ["source"])):
                try:
                    self._db.create_index(RELATIONS, index, keys)
                except Exception:  # noqa: BLE001
                    pass

    # ------------------------------------------------------------------ write

    def save(self, graph: KnowledgeGraph) -> Dict[str, int]:
        """Replace this corpus's graph wholesale.

        A graph is rebuilt from source, so merging an old one with a new one
        would leave entities behind that no longer exist.
        """
        self.clear()
        entities = graph.entities()
        relations = graph.relations()

        for entity in entities:
            self._db.insert(ENTITIES, {
                "corpus": self._corpus, "id": entity.id, "kind": entity.kind,
                "name": entity.name, "qualname": entity.qualname,
                "path": entity.path, "line": entity.line,
                "end_line": entity.end_line, "signature": entity.signature,
                "docstring": entity.docstring,
            })
        for relation in relations:
            self._db.insert(RELATIONS, {
                "corpus": self._corpus, "source": relation.source,
                "target": relation.target, "kind": relation.kind,
                "line": relation.line, "resolved": relation.resolved,
            })
        return {"entities": len(entities), "relations": len(relations)}

    def delete_entity(self, entity_id: str) -> int:
        """Incrementally remove one entity and its relations from storage."""
        corpus = self._corpus
        n = self._db.delete(ENTITIES, lambda r: r.get("corpus") == corpus
                            and r.get("id") == entity_id)
        n += self._db.delete(RELATIONS, lambda r: r.get("corpus") == corpus and (
            r.get("source") == entity_id or r.get("target") == entity_id))
        return n

    def delete_relation(self, relation: Relation) -> int:
        """Incrementally remove one relation from storage."""
        corpus = self._corpus
        return self._db.delete(RELATIONS, lambda r: r.get("corpus") == corpus
                               and r.get("source") == relation.source
                               and r.get("target") == relation.target
                               and r.get("kind") == relation.kind
                               and r.get("line", 0) == relation.line)

    def clear(self) -> None:
        corpus = self._corpus
        self._db.delete(ENTITIES, lambda r: r.get("corpus") == corpus)
        self._db.delete(RELATIONS, lambda r: r.get("corpus") == corpus)

    # ------------------------------------------------------------------- read

    def load(self) -> KnowledgeGraph:
        """Rebuild the graph from storage, parsing nothing."""
        graph = KnowledgeGraph()
        corpus = self._corpus

        for row in self._db.select(ENTITIES, lambda r: r.get("corpus") == corpus):
            graph.add_entity(Entity(
                id=row["id"], kind=row["kind"], name=row["name"],
                qualname=row["qualname"], path=row["path"],
                line=row.get("line", 0), end_line=row.get("end_line", 0),
                signature=row.get("signature", ""), docstring=row.get("docstring", ""),
            ))
        for row in self._db.select(RELATIONS, lambda r: r.get("corpus") == corpus):
            graph.add_relation(Relation(
                source=row["source"], target=row["target"], kind=row["kind"],
                line=row.get("line", 0), resolved=bool(row.get("resolved", True)),
            ))
        return graph

    def is_empty(self) -> bool:
        corpus = self._corpus
        return not self._db.select(ENTITIES, lambda r: r.get("corpus") == corpus)

    def corpora(self) -> List[str]:
        """Every codebase with a stored graph in this database."""
        return sorted({row.get("corpus", "") for row in self._db.select(ENTITIES)})

    def stats(self) -> Dict[str, Any]:
        corpus = self._corpus
        entities = self._db.select(ENTITIES, lambda r: r.get("corpus") == corpus)
        relations = self._db.select(RELATIONS, lambda r: r.get("corpus") == corpus)
        return {
            "corpus": corpus,
            "entities": len(entities),
            "relations": len(relations),
        }
