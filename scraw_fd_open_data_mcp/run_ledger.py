"""Record a run's abandonment count on its ledger row (``policy_runs``).

Why this is its own module
--------------------------
The write is three lines of SQL, but it carries two disciplines that are easy to
lose when inlined into the spider's close hook:

1. **Accounting must never fail a crawl.** A missing column (a DB whose image
   predates the migration), an unreachable ledger, a typo in the URL — all of it
   degrades to one warning line. The crawl has already done its work by then.
2. **"Not reported" and "zero" are different facts — so both get written.** The
   column stays nullable on purpose: NULL means *this run's executor did not
   report* (an older image, or a write that could not happen), and a reader must
   say "not reported" rather than "0 abandoned". But the close hook always has
   the per-run summary in hand, so "zero" is an available fact and gets written
   as ``0``. Without that, the column would read the same for "old executor" and
   "new executor, nothing abandoned" — and the *common* case (a healthy run that
   abandoned nothing) would be the one nobody could read. Measured 2026-11-16:
   six scheduled rounds, all zero-abandonment, all NULL, which is exactly the
   ambiguity this avoids.

Keeping it here (rather than in ``cell_budget``) because that module is pure
per-run state with no I/O; folding a DB write into it would make the state
machine untestable without a database.
"""
from __future__ import annotations

import logging
from typing import Optional

logger = logging.getLogger(__name__)

# Process-level outcome flag: a run that lost a write or failed every cell must
# exit non-zero so the Job is `failed` (and the reconciler closes the row as
# failed), instead of a successful Job that merely wrote zeros.
_RUN_FAILED = False


def reset_outcome() -> None:
    global _RUN_FAILED
    _RUN_FAILED = False


def mark_failed() -> None:
    global _RUN_FAILED
    _RUN_FAILED = True


def failed() -> bool:
    return _RUN_FAILED

_SQL = (
    "UPDATE policy_runs SET rows_abandoned = COALESCE(rows_abandoned, 0) + :n "
    "WHERE job_ref = :job_ref"
)

_OUTCOME_SQL = (
    "UPDATE policy_runs SET detail = :detail WHERE job_ref = :job_ref"
)


def _warn_if_unmatched(job_ref: str, rowcount: int, what: str) -> None:
    """A ledger UPDATE that matched no row is silently lost — say so."""
    if rowcount == 0:
        logger.warning(
            "%s not recorded: no policy_runs row with job_ref=%s "
            "(the run is not tracked; the pod log is the only trace)", what, job_ref)


def record_outcome(
    database_url: Optional[str],
    job_ref: Optional[str],
    *,
    failed: int,
    empty: int,
    engine=None,
) -> bool:
    """Record how many cells FAILED vs were legitimately EMPTY on the run row.

    ``policy_runs`` has no dedicated counters for these yet (adding columns is a
    migration in fd-open-data-mcp); ``detail`` is the existing free-text ledger
    field and survives reconciler close when the Job fails. Recording the
    numbers there is what stops an all-503 run from reading exactly like "no
    data" (both had rows_attempted=0, rows_new=0, rows_abandoned=0).

    Best-effort like :func:`record_abandoned`: never raises into the close hook.
    """
    if not job_ref or failed < 0 or empty < 0 or (failed == 0 and empty == 0):
        return False
    detail = f"cells_failed={int(failed)} cells_empty={int(empty)}"
    try:
        own_engine = engine is None
        if own_engine:
            from sqlalchemy import create_engine

            if not database_url:
                return False
            engine = create_engine(database_url, pool_pre_ping=True)
        try:
            from sqlalchemy import text

            with engine.begin() as conn:
                result = conn.execute(
                    text(_OUTCOME_SQL), {"detail": detail, "job_ref": job_ref})
                rowcount = result.rowcount
        finally:
            if own_engine:
                engine.dispose()
        _warn_if_unmatched(job_ref, rowcount, "cell outcome")
        return True
    except Exception as exc:  # noqa: BLE001 - see module docstring, point 1
        logger.warning(
            "cell outcome not recorded for %s (%s: %s) — the pod log is then "
            "the only trace", job_ref, type(exc).__name__,
            str(exc).splitlines()[0][:160] if str(exc) else "",
        )
        return False


def record_abandoned(
    database_url: Optional[str],
    job_ref: Optional[str],
    count: int,
    *,
    engine=None,
) -> bool:
    """Add ``count`` to ``policy_runs.rows_abandoned`` for ``job_ref``.

    ``count`` may be ``0`` (a run that abandoned nothing): the close hook knows
    the number unconditionally, so writing it is what keeps NULL meaning "did not
    report" only. A negative count is refused — it cannot come from the summary,
    so it means the caller is confused, and inventing a number there is worse
    than leaving the trace to the log line.

    Returns True when the UPDATE ran, False when it was skipped or failed.
    Never raises: the caller is a spider's close hook, where an exception would
    turn a finished crawl into a failed Job.

    ``engine`` is injectable for tests (sqlite in-memory); production passes only
    the URL.
    """
    if not job_ref or count < 0:
        return False
    try:
        own_engine = engine is None
        if own_engine:
            from sqlalchemy import create_engine

            if not database_url:
                return False
            engine = create_engine(database_url, pool_pre_ping=True)
        try:
            from sqlalchemy import text

            with engine.begin() as conn:
                result = conn.execute(text(_SQL), {"n": int(count), "job_ref": job_ref})
                rowcount = result.rowcount
        finally:
            if own_engine:
                engine.dispose()
        _warn_if_unmatched(job_ref, rowcount, "rows_abandoned")
        return True
    except Exception as exc:  # noqa: BLE001 - see module docstring, point 1
        logger.warning(
            "rows_abandoned not recorded for %s (%s: %s) — the ABANDONED log line "
            "is then the only trace", job_ref, type(exc).__name__,
            str(exc).splitlines()[0][:160] if str(exc) else "",
        )
        return False
