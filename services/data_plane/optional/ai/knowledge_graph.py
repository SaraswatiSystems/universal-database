"""
Knowledge Graph - Phase 25 (AI/LLM layer)

A structural map of a codebase: what exists, and what refers to what.

Retrieval finds text that *mentions* something. A graph answers questions that
similarity cannot: what calls this function, what would break if I changed it,
what does this module depend on. Those are the questions someone actually has
when working on an unfamiliar application, and no amount of embedding gets you
there — the answer is a fact about structure, not a resemblance between strings.

Code is unusually well suited to this. Unlike prose, its entities and edges are
explicit and can be *parsed* rather than inferred by a model, so the graph is
exact and free to build. Python is handled by the standard library's `ast`; other
languages fall back to a regex extractor that finds definitions but not calls,
and says so rather than pretending.

Names are resolved in a second pass, once every file has been seen — a call in
one module usually points at a definition in another. Anything that still cannot
be resolved is kept as an *external* edge instead of being dropped, because
"this calls something we do not have" is itself worth knowing.
"""

import ast
import re
from collections import defaultdict, deque
from dataclasses import dataclass, field
from typing import Any, Dict, Iterable, List, Optional, Set, Tuple


# Entity kinds
MODULE = "module"
CLASS = "class"
FUNCTION = "function"
METHOD = "method"

# Relation kinds
DEFINES = "defines"
IMPORTS = "imports"
CALLS = "calls"
INHERITS = "inherits"

EXTERNAL = "external"       # a target outside the ingested corpus


@dataclass
class Entity:
    """Something a codebase defines."""

    id: str                    # "path::qualname", unique within a graph
    kind: str
    name: str
    qualname: str
    path: str
    line: int = 0
    end_line: int = 0
    signature: str = ""
    docstring: str = ""

    def to_dict(self) -> Dict[str, Any]:
        return {
            "id": self.id, "kind": self.kind, "name": self.name,
            "qualname": self.qualname, "path": self.path, "line": self.line,
            "end_line": self.end_line, "signature": self.signature,
            "docstring": self.docstring,
        }


@dataclass
class Relation:
    """A directed edge. `target` may name something outside the corpus."""

    source: str
    target: str
    kind: str
    line: int = 0
    resolved: bool = True

    def to_dict(self) -> Dict[str, Any]:
        return {
            "source": self.source, "target": self.target, "kind": self.kind,
            "line": self.line, "resolved": self.resolved,
        }


class KnowledgeGraph:
    """Entities and the relations between them, with the queries that matter."""

    def __init__(self) -> None:
        self._entities: Dict[str, Entity] = {}
        self._relations: List[Relation] = []
        self._out: Dict[str, List[Relation]] = defaultdict(list)
        self._in: Dict[str, List[Relation]] = defaultdict(list)
        # name -> ids, for resolving a call site to a definition.
        self._by_name: Dict[str, Set[str]] = defaultdict(set)

    # ------------------------------------------------------------------ build

    def add_entity(self, entity: Entity) -> None:
        self._entities[entity.id] = entity
        self._by_name[entity.name].add(entity.id)
        if entity.qualname != entity.name:
            self._by_name[entity.qualname].add(entity.id)

    def add_relation(self, relation: Relation) -> bool:
        """Add an edge; idempotent on (source, target, kind, line).

        Returns False (and adds nothing) when an identical edge exists.
        """
        key = (relation.source, relation.target, relation.kind, relation.line)
        if any((r.source, r.target, r.kind, r.line) == key
               for r in self._out.get(relation.source, ())):
            return False
        self._relations.append(relation)
        self._out[relation.source].append(relation)
        self._in[relation.target].append(relation)
        return True

    def remove_relation(self, relation: Relation) -> bool:
        """Remove one edge (matched by source, target, kind, line)."""
        def same(r: Relation) -> bool:
            return (r.source, r.target, r.kind, r.line) == \
                (relation.source, relation.target, relation.kind, relation.line)
        match = next((r for r in self._relations if same(r)), None)
        if match is None:
            return False
        self._relations.remove(match)
        self._out[match.source].remove(match)
        self._in[match.target].remove(match)
        return True

    def remove_entity(self, entity_id: str) -> int:
        """Remove an entity and every relation touching it.

        Returns the number of relations removed, or -1 if the entity is unknown
        and no relations referenced it.
        """
        entity = self._entities.pop(entity_id, None)
        if entity is not None:
            for name in {entity.name, entity.qualname}:
                ids = self._by_name.get(name)
                if ids is not None:
                    ids.discard(entity_id)
                    if not ids:
                        del self._by_name[name]
        doomed = list(self._out.pop(entity_id, [])) + [
            r for r in self._in.pop(entity_id, []) if r.source != entity_id]
        for r in doomed:
            if r in self._relations:
                self._relations.remove(r)
            if r.source != entity_id and r in self._out.get(r.source, []):
                self._out[r.source].remove(r)
            if r.target != entity_id and r in self._in.get(r.target, []):
                self._in[r.target].remove(r)
        if entity is None and not doomed:
            return -1
        return len(doomed)

    # ---------------------------------------------------------------- reading

    def entity(self, entity_id: str) -> Optional[Entity]:
        return self._entities.get(entity_id)

    def entities(self, kind: Optional[str] = None) -> List[Entity]:
        values = list(self._entities.values())
        return [e for e in values if e.kind == kind] if kind else values

    def relations(self, kind: Optional[str] = None) -> List[Relation]:
        return [r for r in self._relations if r.kind == kind] if kind else list(self._relations)

    def find(self, name: str) -> List[Entity]:
        """Every entity with this name or qualified name."""
        return [self._entities[i] for i in sorted(self._by_name.get(name, ()))]

    # ---------------------------------------------------------------- queries

    def callers(self, entity_id: str) -> List[Entity]:
        """What calls this. The question asked before changing anything."""
        return self._neighbours(entity_id, CALLS, incoming=True)

    def callees(self, entity_id: str) -> List[Entity]:
        """What this calls."""
        return self._neighbours(entity_id, CALLS, incoming=False)

    def subclasses(self, entity_id: str) -> List[Entity]:
        return self._neighbours(entity_id, INHERITS, incoming=True)

    def base_classes(self, entity_id: str) -> List[Entity]:
        return self._neighbours(entity_id, INHERITS, incoming=False)

    def imports(self, entity_id: str) -> List[str]:
        """What a module imports, including targets outside the corpus."""
        return sorted({r.target for r in self._out.get(entity_id, []) if r.kind == IMPORTS})

    def importers(self, entity_id: str) -> List[Entity]:
        return self._neighbours(entity_id, IMPORTS, incoming=True)

    def defined_in(self, entity_id: str) -> Optional[Entity]:
        """The module or class that defines this."""
        for relation in self._in.get(entity_id, []):
            if relation.kind == DEFINES:
                return self._entities.get(relation.source)
        return None

    def _neighbours(self, entity_id: str, kind: str, incoming: bool) -> List[Entity]:
        edges = (self._in if incoming else self._out).get(entity_id, [])
        ids = {(r.source if incoming else r.target) for r in edges if r.kind == kind}
        return [self._entities[i] for i in sorted(ids) if i in self._entities]

    def blast_radius(self, entity_id: str, depth: int = 2) -> List[Tuple[Entity, int]]:
        """Everything that could be affected by changing this, with distance.

        Walks incoming `calls` and `inherits` edges: the things that depend on
        this entity, then the things that depend on those. Breadth-first, so the
        first time an entity is reached is by its shortest path.
        """
        if entity_id not in self._entities:
            return []

        seen = {entity_id}
        out: List[Tuple[Entity, int]] = []
        queue = deque([(entity_id, 0)])

        while queue:
            current, distance = queue.popleft()
            if distance >= depth:
                continue
            for relation in self._in.get(current, []):
                if relation.kind not in (CALLS, INHERITS):
                    continue
                if relation.source in seen or relation.source not in self._entities:
                    continue
                seen.add(relation.source)
                out.append((self._entities[relation.source], distance + 1))
                queue.append((relation.source, distance + 1))
        return out

    def neighbourhood(self, entity_id: str, depth: int = 1) -> List[Entity]:
        """Entities within `depth` hops in either direction.

        Useful as retrieval context: the chunk that matched, plus what it calls
        and what calls it.
        """
        if entity_id not in self._entities:
            return []
        seen = {entity_id}
        queue = deque([(entity_id, 0)])
        out: List[Entity] = []

        while queue:
            current, distance = queue.popleft()
            if distance >= depth:
                continue
            edges = self._out.get(current, []) + self._in.get(current, [])
            for relation in edges:
                for other in (relation.source, relation.target):
                    if other in seen or other not in self._entities:
                        continue
                    seen.add(other)
                    out.append(self._entities[other])
                    queue.append((other, distance + 1))
        return out

    def unresolved(self) -> List[Relation]:
        """Edges pointing outside the corpus — third-party or missing code."""
        return [r for r in self._relations if not r.resolved]

    def stats(self) -> Dict[str, Any]:
        by_kind: Dict[str, int] = defaultdict(int)
        for entity in self._entities.values():
            by_kind[entity.kind] += 1
        by_relation: Dict[str, int] = defaultdict(int)
        for relation in self._relations:
            by_relation[relation.kind] += 1
        return {
            "entities": len(self._entities),
            "relations": len(self._relations),
            "by_kind": dict(by_kind),
            "by_relation": dict(by_relation),
            "unresolved": len(self.unresolved()),
        }


# ══════════════════════════════════════════════════════════════════════════════
# Extraction
# ══════════════════════════════════════════════════════════════════════════════

class PythonExtractor:
    """Reads structure out of Python source with the standard library's parser.

    Exact where it can be: definitions, inheritance, imports and call sites come
    from the syntax tree, not from guessing. Call *targets* are recorded by name
    and resolved later, once the whole corpus is known.
    """

    def extract(self, source: str, path: str) -> Tuple[List[Entity], List[Relation]]:
        try:
            tree = ast.parse(source)
        except SyntaxError:
            # A file that does not parse still exists; record the module so the
            # graph does not silently omit it.
            return [self._module_entity(path, "")], []

        module_id = f"{path}::<module>"
        entities = [self._module_entity(path, ast.get_docstring(tree) or "")]
        relations: List[Relation] = []
        self._walk(tree, path, module_id, "", entities, relations)
        return entities, relations

    @staticmethod
    def _module_entity(path: str, docstring: str) -> Entity:
        return Entity(
            id=f"{path}::<module>", kind=MODULE, name=path.rsplit("/", 1)[-1],
            qualname=path, path=path, line=1, docstring=docstring,
        )

    def _walk(self, node, path, parent_id, prefix, entities, relations) -> None:
        for child in ast.iter_child_nodes(node):
            if isinstance(child, (ast.Import, ast.ImportFrom)):
                relations.extend(self._imports(child, parent_id if prefix == "" else
                                               f"{path}::<module>"))

            elif isinstance(child, ast.ClassDef):
                qualname = f"{prefix}{child.name}"
                entity = Entity(
                    id=f"{path}::{qualname}", kind=CLASS, name=child.name,
                    qualname=qualname, path=path, line=child.lineno,
                    end_line=getattr(child, "end_lineno", child.lineno),
                    signature=f"class {child.name}",
                    docstring=ast.get_docstring(child) or "",
                )
                entities.append(entity)
                relations.append(Relation(parent_id, entity.id, DEFINES, child.lineno))
                for base in child.bases:
                    name = self._name_of(base)
                    if name:
                        relations.append(
                            Relation(entity.id, name, INHERITS, child.lineno, resolved=False)
                        )
                self._walk(child, path, entity.id, f"{qualname}.", entities, relations)

            elif isinstance(child, (ast.FunctionDef, ast.AsyncFunctionDef)):
                qualname = f"{prefix}{child.name}"
                entity = Entity(
                    id=f"{path}::{qualname}",
                    # A function defined inside a class is a method; the
                    # distinction matters when reading a call graph.
                    kind=METHOD if prefix else FUNCTION,
                    name=child.name, qualname=qualname, path=path,
                    line=child.lineno,
                    end_line=getattr(child, "end_lineno", child.lineno),
                    signature=self._signature(child),
                    docstring=ast.get_docstring(child) or "",
                )
                entities.append(entity)
                relations.append(Relation(parent_id, entity.id, DEFINES, child.lineno))

                for call in self._calls(child):
                    relations.append(
                        Relation(entity.id, call[0], CALLS, call[1], resolved=False)
                    )
                self._walk(child, path, entity.id, f"{qualname}.", entities, relations)

    @staticmethod
    def _imports(node, source_id: str) -> List[Relation]:
        out = []
        if isinstance(node, ast.Import):
            for alias in node.names:
                out.append(Relation(source_id, alias.name, IMPORTS, node.lineno, resolved=False))
        else:
            module = node.module or ""
            for alias in node.names:
                target = f"{module}.{alias.name}" if module else alias.name
                out.append(Relation(source_id, target, IMPORTS, node.lineno, resolved=False))
        return out

    def _calls(self, node) -> List[Tuple[str, int]]:
        """Call sites inside a definition, excluding nested definitions.

        A nested function's calls belong to that function, not this one.
        """
        found: List[Tuple[str, int]] = []
        for child in ast.walk(node):
            if isinstance(child, (ast.FunctionDef, ast.AsyncFunctionDef)) and child is not node:
                continue
            if isinstance(child, ast.Call):
                name = self._name_of(child.func)
                if name:
                    found.append((name, child.lineno))
        return found

    @staticmethod
    def _name_of(node) -> Optional[str]:
        if isinstance(node, ast.Name):
            return node.id
        if isinstance(node, ast.Attribute):
            return node.attr          # `self.foo()` and `mod.foo()` both -> "foo"
        return None

    @staticmethod
    def _signature(node) -> str:
        args = [a.arg for a in node.args.args]
        if node.args.vararg:
            args.append(f"*{node.args.vararg.arg}")
        if node.args.kwarg:
            args.append(f"**{node.args.kwarg.arg}")
        prefix = "async def" if isinstance(node, ast.AsyncFunctionDef) else "def"
        return f"{prefix} {node.name}({', '.join(args)})"


# Definitions in languages without a parser here. Finds what exists, not what
# calls what — stated plainly rather than guessed at with regex.
_DEFINITION = re.compile(
    r"^\s*(?:export\s+)?(?:public\s+|private\s+|pub\s+)?"
    r"(?:async\s+)?(?P<kind>function|fn|func|class|struct|interface)\s+(?P<name>\w+)",
    re.MULTILINE,
)


class RegexExtractor:
    """Definitions only, for languages this module cannot parse.

    Deliberately limited: it records what a file defines so the graph is not
    blind to those files, and records no call edges at all rather than inventing
    unreliable ones.
    """

    def extract(self, source: str, path: str) -> Tuple[List[Entity], List[Relation]]:
        module = Entity(
            id=f"{path}::<module>", kind=MODULE, name=path.rsplit("/", 1)[-1],
            qualname=path, path=path, line=1,
        )
        entities = [module]
        relations: List[Relation] = []

        for match in _DEFINITION.finditer(source):
            name = match.group("name")
            kind = CLASS if match.group("kind") in ("class", "struct", "interface") else FUNCTION
            line = source.count("\n", 0, match.start()) + 1
            entity = Entity(
                id=f"{path}::{name}", kind=kind, name=name, qualname=name,
                path=path, line=line, signature=match.group(0).strip(),
            )
            entities.append(entity)
            relations.append(Relation(module.id, entity.id, DEFINES, line))
        return entities, relations


PYTHON_SUFFIXES = {".py", ".pyi"}


class GraphBuilder:
    """Builds a graph from a set of files, then resolves names across them."""

    def __init__(self) -> None:
        self.graph = KnowledgeGraph()
        self._python = PythonExtractor()
        self._regex = RegexExtractor()
        self._pending: List[Relation] = []

    def add_file(self, path: str, source: str) -> int:
        """Extract one file. Returns the number of entities found."""
        suffix = "." + path.rsplit(".", 1)[-1] if "." in path else ""
        extractor = self._python if suffix in PYTHON_SUFFIXES else self._regex
        entities, relations = extractor.extract(source, path)

        for entity in entities:
            self.graph.add_entity(entity)
        for relation in relations:
            if relation.resolved:
                self.graph.add_relation(relation)
            else:
                self._pending.append(relation)
        return len(entities)

    def build(self) -> KnowledgeGraph:
        """Resolve names to entities, now that every file has been seen.

        A call or base class usually names something defined elsewhere, so this
        cannot happen during extraction. Anything still unresolvable is kept as
        an external edge — knowing that code calls out to something you do not
        have is useful, and dropping it would hide that.
        """
        for relation in self._pending:
            candidates = self.graph.find(relation.target)
            if not candidates:
                self.graph.add_relation(relation)     # external, resolved=False
                continue

            same_file = [e for e in candidates if e.path == self._path_of(relation.source)]
            chosen = (same_file or candidates)[0]
            self.graph.add_relation(
                Relation(relation.source, chosen.id, relation.kind, relation.line, resolved=True)
            )
        self._pending.clear()
        return self.graph

    @staticmethod
    def _path_of(entity_id: str) -> str:
        return entity_id.split("::", 1)[0]


def build_graph(files: Iterable[Tuple[str, str]]) -> KnowledgeGraph:
    """Convenience: build a graph from `(path, source)` pairs."""
    builder = GraphBuilder()
    for path, source in files:
        builder.add_file(path, source)
    return builder.build()
