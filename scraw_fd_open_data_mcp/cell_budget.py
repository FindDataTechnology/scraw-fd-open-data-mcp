"""Per-run stop-loss for cells that no candidate endpoint can serve.

Why this exists
---------------
A crawl expands to ``(concept, entity, date)`` cells and, per cell, walks a
failover chain of endpoints. Two existing mechanisms already prune that walk:
``fetch.suppress`` excludes *permanently* failing paths (a missing callable —
intrinsic to the request) and ``fetch.demote`` reorders endpoints that are
unreachable *from this cluster*. Neither can express the case observed on
2026-11-15: 40 fund entities for which ``fund_etf_hist_sina`` returns a
successful fetch with no row for that entity, so the chain falls through to
``fund_etf_hist_em`` and ``fund_lof_hist_em`` — both 0% successful from that
egress — for every date. Reordering cannot help (sina was already first), and
suppression cannot help (nothing is *permanently* broken; the endpoints do
answer for other entities). The run simply re-walks the full chain for every
date of every such entity until ``activeDeadlineSeconds`` kills it:
measured 3142 + 3132 wasted fetches against 40 entities, 69% of the run.

What this module does
---------------------
Counts consecutive failed cells per ``(concept, entity)`` within one process
(one process == one crawl run) and, once the count reaches the budget, tells
the caller to stop issuing fetches for that pair. Skips are counted so the
run can say "abandoned N cells across M pairs" instead of looking clean.

Deliberately NOT:
- persisted — a new run starts at zero, so a repaired upstream recovers with
  no operator action (same discipline as demotion: make it cheap to retry,
  never a permanent ban);
- keyed on the endpoint — the same endpoint serves other entities fine, which
  is exactly why suppression is the wrong tool here;
- a silent drop — every skipped cell is counted and the reasons are kept for
  the run summary.
"""
from __future__ import annotations

import os
import threading
from typing import Optional

BUDGET_ENV = "SCRAW_CELL_FAILURE_BUDGET"
DEFAULT_BUDGET = 12

_LOCK = threading.Lock()


def budget() -> int:
    """Consecutive failed cells before a ``(concept, entity)`` pair is abandoned.

    ``0`` disables the stop-loss entirely (previous behaviour). An unparsable
    value falls back to the default rather than to "disabled" — a typo must
    not silently turn a stop-loss back into an unbounded retry loop.
    """
    raw = os.environ.get(BUDGET_ENV)
    if raw is None or raw == "":
        return DEFAULT_BUDGET
    try:
        return max(0, int(raw))
    except ValueError:
        return DEFAULT_BUDGET


class _State:
    def __init__(self) -> None:
        self.fail_streak: dict[tuple, int] = {}
        self.abandoned_cells: dict[tuple, int] = {}
        self.endpoints_seen: dict[tuple, set] = {}
        self.cells_seen: dict[tuple, int] = {}
        # Outcome counters. ``empty`` = a candidate answered but had no value
        # (204, legitimate "no data" for e.g. pre-listing dates); ``failed`` =
        # every candidate raised / was unavailable (503). Retries are deduped
        # per (pair, cell) so one flaky cell cannot consume the budget twice.
        self.cells_failed: int = 0
        self.cells_empty: int = 0
        self.failed_cells: dict[tuple, set] = {}
        self.empty_cells: dict[tuple, set] = {}
        self.seen_cells: dict[tuple, set] = {}

    def reset(self) -> None:
        self.fail_streak.clear()
        self.abandoned_cells.clear()
        self.endpoints_seen.clear()
        self.cells_seen.clear()
        self.cells_failed = 0
        self.cells_empty = 0
        self.failed_cells.clear()
        self.empty_cells.clear()
        self.seen_cells.clear()


_STATE = _State()


def _key(pair) -> Optional[tuple]:
    """Normalise a ``(concept_id, entity_type, entity_id)`` triple.

    Returns ``None`` for a cell with no entity (snapshot mode expands to
    per-entity items after the fetch, so there is no pair to attribute to);
    callers then skip the budget entirely.
    """
    if not pair:
        return None
    concept_id, entity_type, entity_id = (list(pair) + [None, None, None])[:3]
    if concept_id is None or entity_id is None:
        return None
    return (concept_id, entity_type, entity_id)


def is_abandoned(pair) -> bool:
    key = _key(pair)
    if key is None:
        return False
    limit = budget()
    if limit == 0:
        return False
    with _LOCK:
        return _STATE.fail_streak.get(key, 0) >= limit


def note_attempt(pair, sources, cell=None) -> None:
    """Record which endpoints this cell actually tried (for the run summary).

    ``cell`` is the cell's identity (its date, or a series sentinel). When it
    is given, a Scrapy retry of the SAME cell does not inflate
    ``cells_attempted``; endpoints are still accumulated.
    """
    key = _key(pair)
    if key is None:
        return
    with _LOCK:
        if cell is None:
            _STATE.cells_seen[key] = _STATE.cells_seen.get(key, 0) + 1
        else:
            seen = _STATE.seen_cells.setdefault(key, set())
            if cell not in seen:
                seen.add(cell)
                _STATE.cells_seen[key] = _STATE.cells_seen.get(key, 0) + 1
        endpoints = _STATE.endpoints_seen.setdefault(key, set())
        for source in sources or ():
            if source:
                endpoints.add(str(source))


def note_success(pair, cell=None) -> None:
    """A cell of this pair produced a value: clear its failure streak.

    If a retry succeeded after an earlier attempt was counted as failed, the
    failure/dedup record is undone so the cell is not reported both ways.
    """
    key = _key(pair)
    if key is None:
        return
    with _LOCK:
        _STATE.fail_streak.pop(key, None)
        if cell is not None:
            if cell in _STATE.failed_cells.get(key, ()):
                _STATE.failed_cells[key].discard(cell)
                _STATE.cells_failed = max(0, _STATE.cells_failed - 1)
            if cell in _STATE.empty_cells.get(key, ()):
                _STATE.empty_cells[key].discard(cell)
                _STATE.cells_empty = max(0, _STATE.cells_empty - 1)


def note_exhausted(pair, cell=None, *, failed: bool = True) -> bool:
    """A cell of this pair produced no value from any candidate.

    ``failed`` separates the two outcomes that used to share this call:
    ``True``  — every candidate raised / was unavailable (a real failure),
    ``False`` — a candidate answered but had no value (empty: the legitimate
    "no data" of a pre-listing date). Only a real failure advances the
    consecutive-failure streak; empty cells are counted separately and must
    never abandon the pair's remaining dates.

    ``cell`` (date / series sentinel) dedupes Scrapy retries of the same cell:
    the first outcome is counted once, later retries of that cell are no-ops.

    Returns True when this FAILURE reached the budget — i.e. the NEXT cell of
    the pair will be skipped. The cell that crosses the line is still counted
    as attempted (its fetch_log rows are real), which is why the boundary is
    ``>=`` here and the skip check is also ``>=``.
    """
    key = _key(pair)
    if key is None:
        return False
    limit = budget()
    with _LOCK:
        if cell is not None:
            if failed and cell in _STATE.failed_cells.get(key, ()):
                streak = _STATE.fail_streak.get(key, 0)
                return limit > 0 and streak >= limit
            if not failed and cell in _STATE.empty_cells.get(key, ()):
                return False
        if failed:
            if cell is not None:
                _STATE.failed_cells.setdefault(key, set()).add(cell)
            _STATE.cells_failed += 1
            streak = _STATE.fail_streak.get(key, 0) + 1
            _STATE.fail_streak[key] = streak
            return limit > 0 and streak >= limit
        if cell is not None:
            _STATE.empty_cells.setdefault(key, set()).add(cell)
        _STATE.cells_empty += 1
        return False


def note_skipped(pair) -> int:
    """Count one abandoned cell; returns the pair's abandoned total."""
    key = _key(pair)
    if key is None:
        return 0
    with _LOCK:
        total = _STATE.abandoned_cells.get(key, 0) + 1
        _STATE.abandoned_cells[key] = total
        return total


def summary() -> dict:
    """Snapshot for the run report. Counts only — no per-cell rows."""
    with _LOCK:
        pairs = [
            {
                "concept_id": key[0],
                "entity_type": key[1],
                "entity_id": key[2],
                "cells_abandoned": cells,
                "cells_attempted": _STATE.cells_seen.get(key, 0),
                "consecutive_failures": _STATE.fail_streak.get(key, 0),
                "endpoints_tried": sorted(_STATE.endpoints_seen.get(key, ())),
                "reason": "no_candidate_has_data",
            }
            for key, cells in sorted(_STATE.abandoned_cells.items())
        ]
        return {
            "budget": budget(),
            "cells_abandoned": sum(_STATE.abandoned_cells.values()),
            "pairs_abandoned": len(_STATE.abandoned_cells),
            "cells_failed": _STATE.cells_failed,
            "cells_empty": _STATE.cells_empty,
            "cells_attempted_total": sum(_STATE.cells_seen.values()),
            # Largest number of cells any single pair planned this run. The
            # budget counts *consecutive* failures of one pair, so a run whose
            # max is below the budget could not have abandoned anything however
            # hopeless the upstreams were — "nothing abandoned" would then be a
            # statement about the plan, not about the data. The close hook uses
            # this to say which of the two it means.
            "max_cells_per_pair": max(_STATE.cells_seen.values(), default=0),
            "pairs": pairs,
        }


def reset() -> None:
    """Clear all counters (tests; also the natural per-run boundary)."""
    with _LOCK:
        _STATE.reset()


def run_produced_nothing_failed() -> bool:
    """True when this run attempted cells and EVERY one of them failed.

    Distinguishes "the upstreams are down" from "these cells have no data":
    an all-empty run is empty, not failed; a run with one success (or with no
    attempt at all) is not failed either.
    """
    summary_now = summary()
    attempted = summary_now.get("cells_attempted_total", 0)
    failed = summary_now["cells_failed"]
    empty = summary_now["cells_empty"]
    return failed > 0 and empty == 0 and attempted - failed <= 0
