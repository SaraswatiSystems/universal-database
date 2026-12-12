"""
Full-Text Search Module - Phase 16

Provides text analysis, inverted indexing, and search capabilities.
"""

from .analyzer import (
    TextAnalyzer,
    Tokenizer,
    PorterStemmer,
    StopWordFilter,
    LowercaseFilter,
    Token,
)
from .inverted_index import (
    InvertedIndex,
    Posting,
    PostingList,
)
from .query_parser import (
    FTSQueryParser,
    FTSQuery,
    QueryType,
)
from .ranking import (
    TFIDFRanker,
    BM25Ranker,
    SearchResult,
)
from .fts_index import (
    FTSIndex,
    FTSConfig,
)
from .persist import FTSPersistError

__all__ = [
    # Analyzer
    'TextAnalyzer',
    'Tokenizer',
    'PorterStemmer',
    'StopWordFilter',
    'LowercaseFilter',
    'Token',
    # Index
    'InvertedIndex',
    'Posting',
    'PostingList',
    # Query
    'FTSQueryParser',
    'FTSQuery',
    'QueryType',
    # Ranking
    'TFIDFRanker',
    'BM25Ranker',
    'SearchResult',
    # FTS Index
    'FTSIndex',
    'FTSConfig',
    'FTSPersistError',
]
