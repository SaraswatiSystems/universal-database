# JSON Query DSL Service (MongoDB-style)

import json
import math
from typing import Any, Callable, Dict, List, Optional
from services.data_plane.optional.query.interface import QueryService


class JSONQueryService(QueryService):
    """MongoDB-style JSON query DSL service."""

    def __init__(self, storage_service, catalog_service, execution_service,
                 rewrite_rows: Optional[Callable[..., int]] = None):
        self._storage = storage_service
        # AUD30-UNSET-F1: facade whole-image rewrite (table, predicate, fn) -> count.
        self._rewrite_rows = rewrite_rows
        self._catalog = catalog_service
        self._execution = execution_service

    def execute(self, query: str) -> Any:
        """Execute JSON query.

        Format: {"operation": "find|insert|update|delete|count|aggregate",
                 "collection": "...", ...}

        Args:
            query: JSON query string

        Returns:
            Query results
        """
        plan = self.parse(query)
        operation = plan.get('operation')

        if operation == 'find':
            return self._execute_find(plan)
        elif operation == 'insert':
            return self._execute_insert(plan)
        elif operation == 'update':
            return self._execute_update(plan)
        elif operation == 'delete':
            return self._execute_delete(plan)
        elif operation == 'count':
            return self._execute_count(plan)
        elif operation == 'aggregate':
            return self._execute_aggregate(plan)
        else:
            raise ValueError(f"Unknown operation: {operation}")

    def parse(self, query: str) -> Dict[str, Any]:
        """Parse JSON query."""
        try:
            plan = json.loads(query)
            if not isinstance(plan, dict):
                raise ValueError("Query must be a JSON object")
            if 'operation' not in plan:
                raise ValueError("Query must specify 'operation'")
            if 'collection' not in plan:
                raise ValueError("Query must specify 'collection'")
            return plan
        except json.JSONDecodeError as e:
            raise ValueError(f"Invalid JSON: {e}")

    def validate(self, query: str) -> bool:
        """Validate JSON query."""
        try:
            self.parse(query)
            return True
        except Exception as e:
            raise ValueError(f"Invalid JSON query: {e}")

    def _execute_find(self, plan: Dict[str, Any]) -> List[Dict[str, Any]]:
        """Execute find operation.

        Format: {
            "operation": "find",
            "collection": "users",
            "filter": {"age": {"$gt": 25}},
            "projection": {"name": 1, "age": 1},
            "sort": {"age": -1},
            "limit": 10,
            "skip": 0
        }
        """
        collection = plan['collection']
        # AUD30-5: validate paging before touching storage.
        skip = self._nonneg_int(plan.get('skip', 0), 'skip')
        limit = plan.get('limit')
        if limit is not None:
            limit = self._nonneg_int(limit, 'limit')
        projection = plan.get('projection')
        if projection is not None:
            self._check_projection(projection)
        sort_spec = plan.get('sort')
        if sort_spec is not None:
            self._check_sort(sort_spec)
        if limit == 0:
            # Decision: limit 0 means "no rows" (SQL LIMIT 0), not Mongo's
            # "no limit". Omit limit (or pass null) for all rows.
            return []

        rows = self._select(collection, plan.get('filter', {}))

        # Sort before projection so excluded fields can still be sort keys.
        if sort_spec:
            rows = self._apply_sort(rows, sort_spec)
        if skip or limit is not None:
            rows = rows[skip:(skip + limit) if limit is not None else None]
        if projection:
            rows = self._apply_projection(rows, projection)
        return rows

    # AUD30-5: the service materialises the matching rows (storage returns a
    # list); refuse result sets larger than this instead of growing without
    # bound. Instances may lower or raise it.
    max_rows: int = 1_000_000

    def _select(self, collection: str, filter_spec: Any) -> List[Dict[str, Any]]:
        """Matching rows for a Mongo-style filter, capped at ``max_rows``."""
        predicate = self._build_filter(filter_spec) if filter_spec else None
        if filter_spec is not None and not isinstance(filter_spec, dict):
            raise ValueError("Filter must be a JSON object")
        rows = self._execution.select(collection, predicate)
        if len(rows) > self.max_rows:
            raise ValueError(f"JSON query matched more than max_rows={self.max_rows} rows")
        return rows

    @staticmethod
    def _nonneg_int(v: Any, name: str) -> int:
        if isinstance(v, bool) or not isinstance(v, int) or v < 0:
            raise ValueError(f"{name} must be a non-negative integer")
        return v

    @staticmethod
    def _check_projection(projection: Any) -> None:
        if not isinstance(projection, dict):
            raise ValueError("projection must be a JSON object")
        for k, v in projection.items():
            if v not in (0, 1) or (not isinstance(v, (int, bool))):
                raise ValueError(f"projection value for {k!r} must be 0, 1, true or false")

    @staticmethod
    def _check_sort(sort_spec: Any) -> None:
        if not isinstance(sort_spec, dict):
            raise ValueError("sort must be a JSON object")
        for k, v in sort_spec.items():
            if isinstance(v, bool) or v not in (1, -1):
                raise ValueError(f"sort direction for {k!r} must be 1 or -1")

    def _execute_count(self, plan: Dict[str, Any]) -> int:
        """Count matching documents (AUD30-3).

        Format: {"operation": "count", "collection": "users", "filter": {...}}
        """
        return len(self._select(plan['collection'], plan.get('filter', {})))

    _ACCUMULATORS = ('$sum', '$count', '$avg', '$min', '$max')

    def _execute_aggregate(self, plan: Dict[str, Any]) -> List[Dict[str, Any]]:
        """Minimal aggregation pipeline (AUD30-3).

        Format: {"operation": "aggregate", "collection": "c", "pipeline": [...]}
        Stages: $match (filter), $group ({"_id": "$field" | null, out:
        {"$sum": "$f" | number, "$count": {}, "$avg"|"$min"|"$max": "$f"}}),
        $sort, $skip, $limit. Anything else raises ValueError. $sum/$avg skip
        non-numeric values (and bools); $min/$max use the find sort order and
        ignore null/missing.
        """
        pipeline = plan.get('pipeline', [])
        if not isinstance(pipeline, list):
            raise ValueError("pipeline must be a list of stages")
        rows: Optional[List[Dict[str, Any]]] = None
        for stage in pipeline:
            if not isinstance(stage, dict) or len(stage) != 1:
                raise ValueError("each pipeline stage must be an object with one key")
            (op, arg), = stage.items()
            if op == '$match':
                if rows is None:
                    rows = self._select(plan['collection'], arg)
                else:
                    pred = self._build_filter(arg)
                    rows = [r for r in rows if pred(r)]
                continue
            if rows is None:
                rows = self._select(plan['collection'], {})
            if op == '$group':
                rows = self._group(rows, arg)
            elif op == '$sort':
                self._check_sort(arg)
                rows = self._apply_sort(rows, arg)
            elif op == '$skip':
                rows = rows[self._nonneg_int(arg, '$skip'):]
            elif op == '$limit':
                rows = rows[:self._nonneg_int(arg, '$limit')]
            else:
                raise ValueError(f"Unsupported aggregation stage: {op}")
        if rows is None:
            rows = self._select(plan['collection'], {})
        return rows

    def _field_ref(self, expr: Any) -> Optional[str]:
        if isinstance(expr, str) and expr.startswith('$') and len(expr) > 1:
            return expr[1:]
        return None

    def _group(self, rows: List[Dict[str, Any]], spec: Any) -> List[Dict[str, Any]]:
        if not isinstance(spec, dict) or '_id' not in spec:
            raise ValueError("$group requires an object with '_id'")
        id_expr = spec['_id']
        id_field = self._field_ref(id_expr)
        if id_expr is not None and id_field is None:
            raise ValueError("$group _id must be null or a '$field' reference")
        accs = []
        for out, acc in spec.items():
            if out == '_id':
                continue
            if not isinstance(acc, dict) or len(acc) != 1:
                raise ValueError(f"$group field {out!r} needs one accumulator")
            (aop, aexpr), = acc.items()
            if aop not in self._ACCUMULATORS:
                raise ValueError(f"Unsupported accumulator: {aop}")
            ref = self._field_ref(aexpr)
            if aop == '$count':
                if aexpr != {}:
                    raise ValueError("$count takes {}")
            elif aop == '$sum' and ref is None:
                if isinstance(aexpr, bool) or not isinstance(aexpr, (int, float)):
                    raise ValueError("$sum takes a '$field' or a number")
            elif ref is None:
                raise ValueError(f"{aop} takes a '$field' reference")
            accs.append((out, aop, ref, aexpr))
        groups: Dict[Any, List[Dict[str, Any]]] = {}
        order: List[Any] = []
        for r in rows:
            gid = None
            if id_field is not None:
                v = self._resolve(r, id_field)
                gid = None if v is self._MISSING else v
            hk = self._group_key(gid)
            if hk not in groups:
                groups[hk] = []
                order.append((hk, gid))
            groups[hk].append(r)
        out_rows = []
        for hk, gid in order:
            members = groups[hk]
            doc: Dict[str, Any] = {'_id': gid}
            for out, aop, ref, aexpr in accs:
                vals = [] if ref is None else [self._resolve(m, ref) for m in members]
                nums = [v for v in vals if isinstance(v, (int, float)) and not isinstance(v, bool)]
                # AUD30-3: NaN is skipped by $min/$max (like non-numerics in
                # $sum/$avg), so the result does not depend on row order.
                present = [v for v in vals if v is not self._MISSING and v is not None
                           and not (isinstance(v, float) and math.isnan(v))]
                if aop == '$count':
                    doc[out] = len(members)
                elif aop == '$sum':
                    doc[out] = sum(nums) if ref is not None else aexpr * len(members)
                elif aop == '$avg':
                    doc[out] = (sum(nums) / len(nums)) if nums else None
                elif aop == '$min':
                    doc[out] = min(present, key=self._sort_key) if present else None
                else:
                    doc[out] = max(present, key=self._sort_key) if present else None
            out_rows.append(doc)
        return out_rows

    @classmethod
    def _group_key(cls, gid: Any) -> tuple:
        """Canonical $group key (AUD30-3), matching the find filter's ==:
        1, True and 1.0 are one group (as are -0.0 and 0), every NaN is one
        group, lists/dicts are keyed element-wise by the same rule. The
        output _id is the first value seen for the group."""
        if isinstance(gid, (bool, int, float)):
            if isinstance(gid, float) and math.isnan(gid):
                return ('nan',)
            return ('n', gid)
        if isinstance(gid, list):
            return ('l', tuple(cls._group_key(v) for v in gid))
        if isinstance(gid, dict):
            return ('d', tuple(sorted(((str(k), cls._group_key(v)) for k, v in gid.items()),
                                      key=lambda kv: kv[0])))
        try:
            hk = ('h', type(gid).__name__, gid)
            hash(hk)
            return hk
        except TypeError:
            return ('r', type(gid).__name__, repr(gid))

    def _execute_insert(self, plan: Dict[str, Any]) -> int:
        """Execute insert operation.

        Format: {
            "operation": "insert",
            "collection": "users",
            "document": {"name": "Alice", "age": 30}
        }
        """
        collection = plan['collection']
        document = plan.get('document')

        if not isinstance(document, dict) or not document:
            raise ValueError("Insert requires 'document' (a non-empty JSON object)")

        self._execution.insert(collection, document)
        return 1

    def _execute_update(self, plan: Dict[str, Any]) -> int:
        """Execute update operation.

        Format: {
            "operation": "update",
            "collection": "users",
            "filter": {"name": "Alice"},
            "update": {"$set": {"age": 31}}
        }
        """
        collection = plan['collection']
        filter_spec = plan.get('filter', {})
        update_spec = plan.get('update', plan.get('set', {}))

        if not update_spec:
            raise ValueError("Update requires 'update'")

        if not isinstance(update_spec, dict):
            raise ValueError("'update' must be a JSON object")
        if filter_spec is not None and not isinstance(filter_spec, dict):
            raise ValueError("Filter must be a JSON object")
        predicate = self._build_filter(filter_spec) if filter_spec else None

        # AUD30-4: operator allowlist. An update is either all operators or
        # all plain fields (plain = replace those fields, the legacy form).
        op_keys = [k for k in update_spec if isinstance(k, str) and k.startswith('$')]
        if not op_keys:
            return self._execution.update(collection, predicate, dict(update_spec))
        if len(op_keys) != len(update_spec):
            raise ValueError("Update cannot mix '$' operators and plain fields")
        for k in op_keys:
            if k not in self._UPDATE_OPS:
                raise ValueError(f"Unsupported update operator: {k}")
        fields: Dict[str, str] = {}
        parts: Dict[str, Dict[str, Any]] = {}
        for op in op_keys:
            body = update_spec[op]
            if not isinstance(body, dict) or not body:
                raise ValueError(f"{op} requires a non-empty JSON object")
            for f, v in body.items():
                if not isinstance(f, str) or not f or f.startswith('$'):
                    raise ValueError(f"{op}: invalid field name {f!r}")
                if f in fields:
                    raise ValueError(f"Field {f!r} appears in both {fields[f]} and {op}")
                fields[f] = op
                if op == '$inc' and (isinstance(v, bool) or not isinstance(v, (int, float))
                                     or (isinstance(v, float) and not math.isfinite(v))):
                    raise ValueError(f"$inc value for {f!r} must be a finite number")
            parts[op] = body
        fixed: Dict[str, Any] = dict(parts.get('$set', {}))
        inc = parts.get('$inc')
        if parts.get('$unset'):
            # AUD30-UNSET-F1: removing a key is a whole-image rewrite by rid
            # through the facade (journal, feeds, CDC). Never delete+reinsert
            # here and never roll back by value (AUD30-4 round 2).
            if self._rewrite_rows is None:
                raise ValueError("$unset is not supported by the JSON query service; "
                                 "use a plain-field update or SQL to rewrite rows")
            return self._apply_unset(collection, predicate, list(parts['$unset']),
                                     fixed, inc or {})
        if not inc:
            return self._execution.update(collection, predicate, fixed)
        return self._apply_inc(collection, predicate, inc, fixed)

    _UPDATE_OPS = ('$set', '$inc', '$unset')

    def _apply_unset(self, collection: str, predicate: Any, unset: List[str],
                     fixed: Dict[str, Any], inc: Dict[str, Any]) -> int:
        """$unset (with optional $set/$inc) via the facade whole-image rewrite.

        Every $inc current value is checked before any write (operands were
        checked finite by the caller); then each row image is copied, the
        $unset keys popped, $set applied, then $inc.
        """
        base = predicate or (lambda r: True)
        if inc:
            for r in self._execution.select(collection, base):
                for f in inc:
                    if f in r:
                        self._check_inc_current(f, r[f])

        def fn(row: Dict[str, Any]) -> Dict[str, Any]:
            new = dict(row)
            for f in unset:
                new.pop(f, None)
            new.update(fixed)
            for f, d in inc.items():
                if f in new:
                    self._check_inc_current(f, new[f])
                    new[f] = new[f] + d
                else:
                    new[f] = d
            return new
        return self._rewrite_rows(collection, base, fn)

    @staticmethod
    def _check_inc_current(f: str, v: Any) -> None:
        if isinstance(v, bool) or not isinstance(v, (int, float)) or (
                isinstance(v, float) and not math.isfinite(v)):
            raise ValueError(f"$inc on non-numeric or non-finite field {f!r}")

    def _apply_inc(self, collection: str, predicate: Any, inc: Dict[str, Any],
                   fixed: Dict[str, Any]) -> int:
        """$inc: read the matches, then one storage update per distinct
        current-value group, ordered so a group's new values never match a
        group still to be written. Every value is checked before any write
        (non-numeric or bool current value -> ValueError, nothing written).
        A missing field is set to the increment (Mongo); null is non-numeric.
        Not atomic against concurrent writers; the facade owns locking.
        """
        base = predicate or (lambda r: True)
        rows = self._execution.select(collection, base)
        incf = list(inc)
        _ABSENT = ('absent',)
        groups: Dict[tuple, int] = {}
        for r in rows:
            key = []
            for f in incf:
                if f not in r:
                    key.append(_ABSENT)
                    continue
                v = r[f]
                self._check_inc_current(f, v)
                key.append((type(v), v))
            groups[tuple(key)] = groups.get(tuple(key), 0) + 1

        def target(key: tuple) -> tuple:
            out = []
            for f, k in zip(incf, key):
                new = inc[f] if k is _ABSENT else k[1] + inc[f]
                out.append((type(new), new))
            return tuple(out)

        lead = next((i for i, f in enumerate(incf) if inc[f] != 0), None)
        if lead is None:
            ordered = list(groups)
        else:
            desc = inc[incf[lead]] > 0
            present = [g for g in groups if g[lead] is not _ABSENT]
            absent = [g for g in groups if g[lead] is _ABSENT]
            ordered = sorted(present, key=lambda g: g[lead][1], reverse=desc) + absent
        remaining = set(ordered)
        for g in ordered:
            remaining.discard(g)
            if target(g) in remaining and target(g) != g:
                raise ValueError("$inc cannot be applied safely to these values")
        if lead is None:            # every increment is 0: only $set/$unset
            return self._execution.update(collection, base, fixed) if fixed else len(rows)
        total = 0
        for g in ordered:
            def gpred(r, _g=g):
                if not base(r):
                    return False
                for f, k in zip(incf, _g):
                    if k is _ABSENT:
                        if f in r:
                            return False
                    elif f not in r or type(r[f]) is not k[0] or r[f] != k[1]:
                        return False
                return True
            data = dict(fixed)
            for f, (_t, v) in zip(incf, target(g)):
                data[f] = v
            total += self._execution.update(collection, gpred, data)
        return total

    def _execute_delete(self, plan: Dict[str, Any]) -> int:
        """Execute delete operation.

        Format: {
            "operation": "delete",
            "collection": "users",
            "filter": {"age": {"$lt": 18}}
        }
        """
        collection = plan['collection']
        filter_spec = plan.get('filter', {})

        if filter_spec:
            predicate = self._build_filter(filter_spec)
        else:
            predicate = None

        return self._execution.delete(collection, predicate)

    _MISSING = object()

    @classmethod
    def _resolve(cls, row: Any, path: str) -> Any:
        """Resolve a dotted path (``a.b.0.c``) against a row.

        Dict segments are looked up by key; list segments by integer index.
        Returns ``_MISSING`` when any segment is absent. A top-level key that
        literally contains dots wins over path traversal.
        """
        if isinstance(row, dict) and path in row:
            return row[path]
        cur = row
        for seg in path.split('.'):
            if isinstance(cur, dict):
                if seg not in cur:
                    return cls._MISSING
                cur = cur[seg]
            elif isinstance(cur, list) and seg.isdigit():
                idx = int(seg)
                if idx >= len(cur):
                    return cls._MISSING
                cur = cur[idx]
            else:
                return cls._MISSING
        return cur

    @classmethod
    def _equals(cls, actual: Any, expected: Any) -> bool:
        """Mongo equality: null matches missing; a list matches if it equals or contains."""
        if actual is cls._MISSING:
            return expected is None
        if actual == expected:
            return True
        return isinstance(actual, list) and not isinstance(expected, list) and expected in actual

    @staticmethod
    def _comparable(a: Any, b: Any) -> bool:
        if a is None or b is None or isinstance(a, bool) != isinstance(b, bool):
            return False
        num = (int, float)
        if isinstance(a, num) and isinstance(b, num):
            return True
        return type(a) is type(b)

    def _build_filter(self, filter_spec: Dict[str, Any]) -> callable:
        """Build filter predicate from MongoDB-style filter.

        Supports: {field: value}, {field: {$gt: val}}, dotted paths
        (``meta.a.b``, ``tags.0``), $and/$or/$nor. Unknown top-level ``$``
        operators raise ValueError.
        """
        if not isinstance(filter_spec, dict):
            raise ValueError("Filter must be a JSON object")
        conditions = []

        for field, condition in filter_spec.items():
            if field in ('$and', '$or', '$nor'):
                if not isinstance(condition, list) or not condition:
                    raise ValueError(f"{field} requires a non-empty list")
                subs = [self._build_filter(c) for c in condition]
                if field == '$and':
                    conditions.append(lambda row, _p=subs: all(p(row) for p in _p))
                elif field == '$or':
                    conditions.append(lambda row, _p=subs: any(p(row) for p in _p))
                else:
                    conditions.append(lambda row, _p=subs: not any(p(row) for p in _p))
            elif field.startswith('$'):
                raise ValueError(f"Unknown top-level operator: {field}")
            elif isinstance(condition, dict) and condition and all(
                    isinstance(k, str) and k.startswith('$') for k in condition):
                for op, value in condition.items():
                    conditions.append(self._build_operator_condition(field, op, value))
            else:
                conditions.append(
                    lambda row, f=field, v=condition: self._equals(self._resolve(row, f), v))

        if not conditions:
            return lambda row: True
        if len(conditions) == 1:
            return conditions[0]
        return lambda row: all(c(row) for c in conditions)

    def _build_operator_condition(self, field: str, operator: str, value: Any) -> callable:
        """Build condition for MongoDB operator.

        Ordering operators never match missing/null fields or values of an
        incomparable type (Mongo semantics) instead of raising TypeError.
        """
        get = lambda row: self._resolve(row, field)
        M = self._MISSING
        if operator == '$eq':
            return lambda row: self._equals(get(row), value)
        if operator == '$ne':
            return lambda row: not self._equals(get(row), value)
        if operator in ('$gt', '$gte', '$lt', '$lte'):
            cmp = {'$gt': lambda a, b: a > b, '$gte': lambda a, b: a >= b,
                   '$lt': lambda a, b: a < b, '$lte': lambda a, b: a <= b}[operator]

            def _ord(row):
                a = get(row)
                return a is not M and self._comparable(a, value) and cmp(a, value)
            return _ord
        if operator in ('$in', '$nin'):
            if not isinstance(value, list):
                raise ValueError(f"{operator} requires a list")
            hit = lambda row: any(self._equals(get(row), v) for v in value)
            return hit if operator == '$in' else (lambda row: not hit(row))
        if operator == '$exists':
            return lambda row: (get(row) is not M) == bool(value)
        raise ValueError(f"Unknown operator: {operator}")

    def _apply_projection(self, rows: List[Dict], projection: Dict[str, int]) -> List[Dict]:
        """Apply projection to results.

        projection: {"name": 1, "age": 1} - include fields (dotted paths allowed)
        projection: {"password": 0} - exclude fields
        """
        if not rows:
            return rows

        has_inclusion = any(v == 1 for v in projection.values())
        has_exclusion = any(v == 0 for v in projection.values())

        if has_inclusion and has_exclusion:
            raise ValueError("Cannot mix inclusion and exclusion in projection")

        result = []
        for row in rows:
            if has_inclusion:
                new_row = {}
                for k, v in projection.items():
                    if v == 1:
                        val = self._resolve(row, k)
                        new_row[k] = None if val is self._MISSING else val
            else:
                new_row = {k: v for k, v in row.items() if k not in projection or projection[k] != 0}
            result.append(new_row)

        return result

    @classmethod
    def _sort_key(cls, v: Any) -> tuple:
        """Total order across types: missing/null < numbers < strings < others."""
        if v is cls._MISSING or v is None:
            return (0, 0)
        if isinstance(v, bool):
            return (3, int(v))
        if isinstance(v, (int, float)):
            return (1, v)
        if isinstance(v, str):
            return (2, v)
        return (4, repr(v))

    def _apply_sort(self, rows: List[Dict], sort_spec: Dict[str, int]) -> List[Dict]:
        """Apply sorting to results.

        sort_spec: {"age": 1} - ascending, {"age": -1} - descending
        """
        if not rows:
            return rows

        # Sort by multiple fields
        for field, direction in reversed(list(sort_spec.items())):
            rows = sorted(rows, key=lambda r, f=field: self._sort_key(self._resolve(r, f)),
                          reverse=(direction == -1))

        return rows
