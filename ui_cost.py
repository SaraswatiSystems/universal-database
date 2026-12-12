"""Pure cost-estimate helpers for the usage/FinOps view (UI2-5f).

No I/O, no engine access. Input is the output of ``ui_usage`` (a ``summary``
or ``me`` payload with ``totals``, and/or a ``tables`` payload with
``tables``). Output is a proxy estimate in the admin-configured currency.

Rules (docs/FAILED_ATTEMPTS.md UI2-5b/5e):
- every number comes only from the given (already viewer-scoped) usage;
- a restricted table (``rows_restricted`` or no byte figure) is never priced:
  it is listed as partial with ``cost: None``;
- an item priced from ``bytes_estimate`` is marked partial;
- any partial item makes ``partial: True`` on the whole result.

Money is computed with ``Decimal`` and rounded half-up to 2 decimals.
"""

import math
import re
from decimal import ROUND_HALF_UP, Decimal, localcontext
from typing import Any, Dict, List, Optional

CURRENCY_RE = re.compile(r"[A-Z]{3}")
PRICE_KEYS = ("storage_gb_month", "requests_per_million", "sql_statement", "cpu_second")
STRING_KEYS = {"currency": 3, "label": 64, "note": 256}
ALLOWED_KEYS = frozenset(PRICE_KEYS) | frozenset(STRING_KEYS)
MAX_PRICE = Decimal("1e12")
MAX_QUANTITY = Decimal("1e30")
GB = Decimal(1024 ** 3)
CENT = Decimal("0.01")
BASIS = "proxy estimate"


class PriceTableError(ValueError):
    """Raised when a price table is malformed."""


def _num(key: str, v: Any) -> Decimal:
    if isinstance(v, bool) or not isinstance(v, (int, float)):
        raise PriceTableError(f"{key} must be a number")
    if isinstance(v, float) and not math.isfinite(v):
        raise PriceTableError(f"{key} must be finite")
    d = Decimal(str(v)) if isinstance(v, float) else Decimal(v)
    if d < 0:
        raise PriceTableError(f"{key} must be non-negative")
    if d > MAX_PRICE:
        raise PriceTableError(f"{key} is too large")
    return d


def validate_price_table(body: Any) -> Dict[str, Any]:
    """Validate a ``usage.prices`` body; return a normalised copy.

    Raises:
        PriceTableError: non-dict, unknown key, bad currency, missing price,
        non-finite/negative/huge price, over-long or non-string text.
    """
    if not isinstance(body, dict):
        raise PriceTableError("price table must be an object")
    unknown = [k for k in body if k not in ALLOWED_KEYS]
    if unknown:
        raise PriceTableError("unknown field(s): " + ", ".join(sorted(map(str, unknown)))[:200])
    cur = body.get("currency")
    if not isinstance(cur, str) or not CURRENCY_RE.fullmatch(cur):
        raise PriceTableError("currency must be a 3-letter upper-case code")
    out: Dict[str, Any] = {"currency": cur}
    for k, cap in STRING_KEYS.items():
        if k == "currency" or k not in body:
            continue
        v = body[k]
        if not isinstance(v, str) or len(v) > cap:
            raise PriceTableError(f"{k} must be a string of at most {cap} chars")
        out[k] = v
    if not any(k in body for k in PRICE_KEYS):
        raise PriceTableError("at least one price is required")
    for k in PRICE_KEYS:
        out[k] = float(_num(k, body[k])) if k in body else 0.0
    return out


def _money(d: Decimal) -> str:
    with localcontext() as ctx:
        ctx.prec = 100  # 1e30 quantity x 1e12 price still quantizes exactly
        return str(d.quantize(CENT, rounding=ROUND_HALF_UP))


def _qty(v: Any) -> Optional[Decimal]:
    """Non-negative finite quantity as Decimal, else None."""
    if isinstance(v, bool) or not isinstance(v, (int, float)):
        return None
    if isinstance(v, float) and not math.isfinite(v):
        return None
    d = Decimal(str(v)) if isinstance(v, float) else Decimal(v)
    if d < 0:
        return None
    return min(d, MAX_QUANTITY)


def _price(prices: Dict[str, Any], k: str) -> Decimal:
    return Decimal(str(prices.get(k, 0) or 0))


def estimate_cost(usage: Any, prices: Dict[str, Any]) -> Dict[str, Any]:
    """Proxy cost estimate from ``ui_usage`` output and a validated price table.

    Returns ``{currency, items, total, partial, partial_items, basis}``. Money
    values are decimal strings with 2 places (JSON-safe, no float drift).
    Restricted tables get ``cost: None`` and are never folded into ``total``.
    ``total`` is the sum of the rounded (2 dp) line items, so it always equals
    what the listed items add up to. Invalid quantities (inf/NaN/negative)
    and a truncated table list mark the result partial.
    """
    with localcontext() as ctx:
        ctx.prec = 100
        return _estimate(usage, validate_price_table(prices))


def _estimate(usage: Any, prices: Dict[str, Any]) -> Dict[str, Any]:
    usage = usage if isinstance(usage, dict) else {}
    items: List[Dict[str, Any]] = []
    totals = usage.get("totals") if isinstance(usage.get("totals"), dict) else {}

    def counter_item(name: str, qty_key: str, price_key: str, divisor: Decimal) -> None:
        raw = totals.get(qty_key)
        if raw is None:
            return
        q = _qty(raw)
        if q is None:
            items.append({"item": name, "quantity": None,
                          "unit_price": prices[price_key], "cost": None,
                          "partial": True, "reason": "invalid quantity"})
            return
        items.append({"item": name, "quantity": float(q) if q % 1 else int(q),
                      "unit_price": prices[price_key],
                      "cost": _money(q / divisor * _price(prices, price_key)),
                      "partial": False})

    if totals:
        counter_item("requests", "requests", "requests_per_million", Decimal(1_000_000))
        counter_item("sql_statements", "sql_statements", "sql_statement", Decimal(1))
        counter_item("cpu_seconds", "latency_total_ms", "cpu_second", Decimal(1000))

    tables = usage.get("tables") if isinstance(usage.get("tables"), list) else []
    for t in tables:
        if not isinstance(t, dict):
            continue
        name = str(t.get("table", ""))[:256]
        b = None if t.get("rows_restricted") else _qty(t.get("bytes"))
        est = False
        if b is None and not t.get("rows_restricted"):
            b = _qty(t.get("bytes_estimate"))
            est = b is not None
        if b is None:
            items.append({"item": "storage", "table": name, "quantity": None,
                          "unit_price": prices["storage_gb_month"], "cost": None,
                          "partial": True, "reason": "restricted"
                          if t.get("rows_restricted") else
                          ("invalid quantity" if t.get("bytes") is not None
                           or t.get("bytes_estimate") is not None else "no size")})
            continue
        items.append({"item": "storage", "table": name, "quantity": int(b),
                      "unit_price": prices["storage_gb_month"],
                      "cost": _money(b / GB * _price(prices, "storage_gb_month")),
                      "partial": est, **({"reason": "estimate"} if est else {})})

    if usage.get("truncated") is True:
        items.append({"item": "storage", "table": None, "quantity": None,
                      "unit_price": prices["storage_gb_month"], "cost": None,
                      "partial": True, "reason": "table list truncated"})
    total = sum((Decimal(i["cost"]) for i in items if i["cost"] is not None), Decimal(0))
    partial_items = [i.get("table") or i["item"] for i in items if i["partial"]]
    return {"currency": prices["currency"], "items": items, "total": _money(total),
            "partial": bool(partial_items), "partial_items": partial_items,
            "basis": BASIS}
