"""
AI/LLM Layer - Phase 25

Retrieval and context management for LLM applications, built on the database's
existing vector index, FTS/BM25 index, and storage engines.

Four capabilities:

- **Chunking** — split documents into retrievable pieces without cutting facts
  in half.
- **Hybrid retrieval** — dense + BM25 fused with Reciprocal Rank Fusion, so the
  two retrievers rescue each other's misses instead of vetoing them.
- **Semantic cache** — reuse answers to questions that mean the same thing.
- **Conversation memory** — assemble a context window that fits a token budget.

Every model dependency is injected as a callable (`embed_fn`, `summarize_fn`,
`score_fn`), so this package keeps the project's zero-dependency guarantee and
stays testable without a model.

Quick start:

    from services.data_plane.optional.ai import (
        RecursiveChunker, HybridRetriever, create_fts_index,
    )
    from services.data_plane.optional.vector_index.vector_service import (
        BruteForceVectorIndex,
    )

    chunks = RecursiveChunker(chunk_size=512).split(document, document_id="doc1")

    retriever = HybridRetriever(
        BruteForceVectorIndex(dimension=768, metric="cosine"),
        create_fts_index(),
        embed_fn=my_embedder,
    )
    retriever.add_many(
        [{"doc_id": f"doc1:{c.index}", "text": c.text} for c in chunks]
    )
    hits = retriever.search("how do I rotate the join token?", k=5)
"""

from .chunking import (
    CHARS_PER_TOKEN,
    Chunk,
    CodeChunker,
    RecursiveChunker,
    SemanticChunker,
    estimate_tokens,
)
from .corpus import (
    CorpusMismatch,
    CorpusRecord,
    CorpusStore,
)
from .graph_store import GraphStore
from .knowledge_graph import (
    CALLS,
    CLASS,
    DEFINES,
    Entity,
    FUNCTION,
    GraphBuilder,
    IMPORTS,
    INHERITS,
    KnowledgeGraph,
    METHOD,
    MODULE,
    PythonExtractor,
    Relation,
    build_graph,
)
from .memory import (
    ConversationMemory,
    Message,
    Thread,
)
from .retrieval import (
    DEFAULT_RRF_K,
    HybridRetriever,
    Reranker,
    ScoredDoc,
    create_fts_index,
    reciprocal_rank_fusion,
)
from .semantic_cache import (
    CacheEntry,
    CacheHit,
    SemanticCache,
    cosine_similarity,
)

__all__ = [
    # chunking
    "Chunk",
    "RecursiveChunker",
    "CodeChunker",
    "SemanticChunker",
    "estimate_tokens",
    "CHARS_PER_TOKEN",
    # retrieval
    "HybridRetriever",
    "Reranker",
    "ScoredDoc",
    "reciprocal_rank_fusion",
    "create_fts_index",
    "DEFAULT_RRF_K",
    # knowledge graph
    "KnowledgeGraph",
    "GraphStore",
    "GraphBuilder",
    "build_graph",
    "Entity",
    "Relation",
    "PythonExtractor",
    "MODULE", "CLASS", "FUNCTION", "METHOD",
    "DEFINES", "IMPORTS", "CALLS", "INHERITS",
    # corpus persistence
    "CorpusStore",
    "CorpusRecord",
    "CorpusMismatch",
    # semantic cache
    "SemanticCache",
    "CacheEntry",
    "CacheHit",
    "cosine_similarity",
    # memory
    "ConversationMemory",
    "Thread",
    "Message",
]
