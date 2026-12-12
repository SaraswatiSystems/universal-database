"""
Conversation Memory - Phase 25 (AI/LLM layer)

Stores conversation threads and assembles the message window sent to a model.

The hard part is not storage, it is deciding what to leave out. A context window
is a fixed budget, and every token spent on stale turns is one unavailable to the
current question. Worse, accuracy degrades as irrelevant text fills the window
("context rot"), so an over-full context is actively harmful rather than merely
wasteful.

This module offers three windowing strategies, in increasing order of cost:

- `recent`   — keep the newest turns that fit. Cheap, and loses old facts.
- `summary`  — keep the newest turns plus a summary of what was dropped.
- `relevant` — keep the newest turns plus older turns retrieved by similarity
               to the current question.
"""

import threading
import time
import uuid
from dataclasses import dataclass, field
from typing import Any, Callable, Dict, Iterable, List, Optional

from .chunking import estimate_tokens


ROLES = ("system", "user", "assistant", "tool")


@dataclass
class Message:
    """One turn in a conversation."""

    role: str
    content: str
    message_id: str = field(default_factory=lambda: uuid.uuid4().hex)
    thread_id: Optional[str] = None
    created_at: float = field(default_factory=time.time)
    metadata: Dict[str, Any] = field(default_factory=dict)
    # Populated only when a strategy needs similarity search.
    vector: Optional[List[float]] = None

    def __post_init__(self):
        if self.role not in ROLES:
            raise ValueError(f"role must be one of {ROLES}, got {self.role!r}")

    @property
    def token_estimate(self) -> int:
        return estimate_tokens(self.content)

    def to_dict(self) -> Dict[str, Any]:
        """The OpenAI-shaped form, which is what callers actually send."""
        return {"role": self.role, "content": self.content}


@dataclass
class Thread:
    """A conversation, plus any rolling summary of turns already evicted."""

    thread_id: str
    created_at: float = field(default_factory=time.time)
    messages: List[Message] = field(default_factory=list)
    summary: str = ""
    metadata: Dict[str, Any] = field(default_factory=dict)

    @property
    def token_estimate(self) -> int:
        return sum(m.token_estimate for m in self.messages)


class ConversationMemory:
    """Thread storage plus context-window assembly.

    Args:
        embed_fn: Needed only for the `relevant` strategy.
        summarize_fn: Maps a list of messages to a short summary string. Needed
            only for the `summary` strategy. Typically a small local model.
        max_messages: Hard cap per thread; oldest are dropped beyond it.
    """

    RECENT = "recent"
    SUMMARY = "summary"
    RELEVANT = "relevant"

    def __init__(
        self,
        embed_fn: Optional[Callable[[List[str]], List[List[float]]]] = None,
        summarize_fn: Optional[Callable[[List[Message]], str]] = None,
        max_messages: int = 1000,
    ):
        self._embed = embed_fn
        self._summarize = summarize_fn
        self.max_messages = max_messages
        self._threads: Dict[str, Thread] = {}
        self._lock = threading.RLock()

    # ------------------------------------------------------------------ threads

    def create_thread(
        self, thread_id: Optional[str] = None, metadata: Optional[Dict[str, Any]] = None
    ) -> Thread:
        tid = thread_id or uuid.uuid4().hex
        with self._lock:
            if tid in self._threads:
                raise ValueError(f"thread {tid!r} already exists")
            thread = Thread(thread_id=tid, metadata=dict(metadata) if metadata else {})
            self._threads[tid] = thread
        return thread

    def get_thread(self, thread_id: str) -> Thread:
        thread = self._threads.get(thread_id)
        if thread is None:
            raise KeyError(f"unknown thread: {thread_id}")
        return thread

    def delete_thread(self, thread_id: str) -> bool:
        with self._lock:
            return self._threads.pop(thread_id, None) is not None

    def list_threads(self) -> List[str]:
        with self._lock:
            return list(self._threads)

    # ----------------------------------------------------------------- messages

    def append(
        self,
        thread_id: str,
        role: str,
        content: str,
        metadata: Optional[Dict[str, Any]] = None,
        embed: bool = False,
    ) -> Message:
        """Add a turn. Creates the thread if it does not exist yet."""
        message = Message(
            role=role, content=content, thread_id=thread_id,
            metadata=dict(metadata) if metadata else {},
        )
        if embed:
            if self._embed is None:
                raise ValueError("embed=True requires an embed_fn")
            message.vector = self._embed([content])[0]

        with self._lock:
            thread = self._threads.get(thread_id) or self.create_thread(thread_id)
            thread.messages.append(message)
            self._trim(thread)
        return message

    def _trim(self, thread: Thread) -> None:
        """Bound the thread to `max_messages` (at least 1).

        Policy: the newest non-system message (normally the turn just
        appended) is always kept. Older non-system turns are dropped first,
        oldest first; if system messages alone still exceed the cap, the
        oldest system messages are dropped too, so the thread never grows
        beyond `max_messages`.
        """
        cap = max(1, self.max_messages)
        msgs = thread.messages
        if len(msgs) <= cap:
            return
        newest_ns = next((i for i in range(len(msgs) - 1, -1, -1)
                          if msgs[i].role != "system"), None)
        drop = set()
        excess = len(msgs) - cap
        for i, m in enumerate(msgs):
            if excess <= 0:
                break
            if m.role != "system" and i != newest_ns:
                drop.add(i)
                excess -= 1
        for i, m in enumerate(msgs):
            if excess <= 0:
                break
            if m.role == "system":
                drop.add(i)
                excess -= 1
        msgs[:] = [m for i, m in enumerate(msgs) if i not in drop]

    def extend(self, thread_id: str, messages: Iterable[Dict[str, Any]]) -> int:
        count = 0
        for m in messages:
            self.append(thread_id, m["role"], m["content"], m.get("metadata"))
            count += 1
        return count

    # ------------------------------------------------------- window construction

    def window(
        self,
        thread_id: str,
        max_tokens: int = 4096,
        strategy: str = RECENT,
        query: Optional[str] = None,
        reserve_tokens: int = 512,
    ) -> List[Dict[str, Any]]:
        """Assemble the messages to send, newest-biased, within budget.

        Args:
            thread_id: Which conversation.
            max_tokens: Total context budget.
            strategy: `recent`, `summary`, or `relevant`.
            query: Current question; required for `relevant`.
            reserve_tokens: Held back for the model's reply, so a full window
                does not leave zero room to answer.

        Returns:
            OpenAI-shaped message dicts, oldest first.
        """
        thread = self.get_thread(thread_id)
        budget = max_tokens - reserve_tokens
        if budget <= 0:
            raise ValueError("reserve_tokens leaves no room for context")

        # System messages are instructions, not history: they are always kept,
        # and their cost comes off the top.
        with self._lock:
            snapshot = list(thread.messages)
        system = [m for m in snapshot if m.role == "system"]
        history = [m for m in snapshot if m.role != "system"]
        budget -= sum(m.token_estimate for m in system)
        if budget <= 0:
            return [m.to_dict() for m in system]

        if strategy == self.RECENT:
            kept, _ = self._fit_recent(history, budget)
        elif strategy == self.SUMMARY:
            kept = self._with_summary(thread, history, budget)
        elif strategy == self.RELEVANT:
            kept = self._with_relevant(history, budget, query)
        else:
            raise ValueError(f"unknown strategy: {strategy!r}")

        return [m.to_dict() for m in system] + [m.to_dict() for m in kept]

    @staticmethod
    def _fit_recent(history: List[Message], budget: int):
        """Walk backwards keeping whole messages that fit. Returns (kept, dropped)."""
        kept: List[Message] = []
        used = 0
        for message in reversed(history):
            cost = message.token_estimate
            if used + cost > budget:
                break
            kept.append(message)
            used += cost
        kept.reverse()
        dropped = history[: len(history) - len(kept)]
        return kept, dropped

    def _with_summary(self, thread: Thread, history: List[Message], budget: int):
        """Keep recent turns, and represent the rest as a summary message."""
        kept, dropped = self._fit_recent(history, budget)
        if not dropped:
            return kept

        if self._summarize is not None:
            summary_text = self._summarize(dropped)
        elif thread.summary:
            summary_text = thread.summary
        else:
            # No summariser: say plainly that history was elided rather than let
            # the model assume it has the whole conversation.
            summary_text = f"[{len(dropped)} earlier messages omitted]"

        thread.summary = summary_text
        note = Message(role="system", content=f"Earlier context: {summary_text}",
                       thread_id=thread.thread_id)

        # Re-fit, since the summary itself costs tokens.
        remaining = budget - note.token_estimate
        if remaining <= 0:
            return kept
        kept, _ = self._fit_recent(history, remaining)
        return [note] + kept

    def _with_relevant(self, history: List[Message], budget: int, query: Optional[str]):
        """Keep recent turns, then backfill with older ones similar to `query`."""
        if not query:
            raise ValueError("strategy='relevant' requires a query")
        if self._embed is None:
            raise ValueError("strategy='relevant' requires an embed_fn")

        # Reserve part of the budget for recency; a conversation that loses its
        # last turn is incoherent regardless of what else it retrieves.
        recent_budget = max(1, budget // 2)
        kept, older = self._fit_recent(history, recent_budget)
        if not older:
            return kept

        remaining = budget - sum(m.token_estimate for m in kept)
        query_vector = self._embed([query])[0]

        missing = [m for m in older if m.vector is None]
        if missing:
            for message, vector in zip(missing, self._embed([m.content for m in missing])):
                message.vector = vector

        from .semantic_cache import cosine_similarity
        scored = sorted(
            older, key=lambda m: -cosine_similarity(query_vector, m.vector or [])
        )

        chosen: List[Message] = []
        for message in scored:
            cost = message.token_estimate
            if cost > remaining:
                continue
            chosen.append(message)
            remaining -= cost

        # Restore chronological order: a model reading turns out of sequence
        # will misattribute who said what.
        order = {m.message_id: i for i, m in enumerate(history)}
        return sorted(chosen + kept, key=lambda m: order.get(m.message_id, 0))

    # --------------------------------------------------------------- inspection

    def search(
        self, thread_id: str, query: str, k: int = 5
    ) -> List[Message]:
        """Find the `k` turns in a thread most similar to `query`."""
        if self._embed is None:
            raise ValueError("search requires an embed_fn")
        thread = self.get_thread(thread_id)
        candidates = [m for m in thread.messages if m.role != "system"]
        if not candidates:
            return []

        missing = [m for m in candidates if m.vector is None]
        if missing:
            for message, vector in zip(missing, self._embed([m.content for m in missing])):
                message.vector = vector

        from .semantic_cache import cosine_similarity
        query_vector = self._embed([query])[0]
        return sorted(
            candidates, key=lambda m: -cosine_similarity(query_vector, m.vector or [])
        )[:k]

    def stats(self, thread_id: str) -> Dict[str, Any]:
        thread = self.get_thread(thread_id)
        by_role: Dict[str, int] = {}
        for message in thread.messages:
            by_role[message.role] = by_role.get(message.role, 0) + 1
        return {
            "thread_id": thread_id,
            "messages": len(thread.messages),
            "tokens": thread.token_estimate,
            "by_role": by_role,
            "has_summary": bool(thread.summary),
        }
