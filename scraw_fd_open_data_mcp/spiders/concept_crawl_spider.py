"""ConceptCrawlSpider - the crawl mode of the unified crawler.

Consumes a ``CrawlPlan`` (path via the ``plan`` spider arg), lazily expands
``(concept x entity x date)`` and yields one synthetic ``fetch://`` Scrapy Request per
tuple. The ``FetchHandler`` download handler (see ``fetch_handler.py``) calls the shared
``fd_open_data_mcp`` adapter registry + ``run_upstream`` for each, returning the extracted
value; ``parse`` turns it into an ``ObservationItem`` that the pipeline upserts into
``semantic_observations`` (crawl warms the read-cache, design D3).

The ``fetch://`` URL encodes ``(source, command, params)`` so the template-mandated
``scrapy_redis`` RFPDupeFilter dedups by the logical fetch identity (design D7) -
pause/resume and cross-pod distribution do not re-emit items.
"""
from __future__ import annotations

import datetime as dt
import json
import os
import urllib.parse

import scrapy
from sqlalchemy import bindparam, create_engine, text


class ConceptCrawlSpider(scrapy.Spider):
    name = "concept_crawl"

    def __init__(self, plan: str | None = None, **kwargs):
        super().__init__(**kwargs)
        if not plan:
            raise ValueError("ConceptCrawlSpider requires a CrawlPlan path: -a plan=path.json")
        with open(plan, "r", encoding="utf-8") as f:
            self.plan = json.load(f)
        # The cell-failure budget is PER RUN (see cell_budget): zero the counters
        # at the start of every crawl so a second crawl in the same process (or a
        # re-run after a repaired upstream) never inherits an abandoned pair.
        from scraw_fd_open_data_mcp import cell_budget as _budget

        _budget.reset()
        # Run counters (concept-crawl-executor): how many requests this run
        # emitted vs how many real upstream attempts the failover chains made —
        # a gap between them is failover, not duplication.
        self.requests_emitted = 0
        self.upstream_attempts = 0

    @property
    def db_url(self) -> str:
        return self.settings["FD_OPEN_DATA_MCP_DATABASE_URL"]

    def _register_egress(self) -> None:
        """Self-register this worker's egress as a per-cluster direct proxy so the
        circuit breaker tracks bans per egress IP across the fleet
        (add-multi-cluster-master-db). No-op when SCRAW_CLUSTER_ID is unset
        (legacy single-cluster mode)."""
        raw = os.environ.get("SCRAW_CLUSTER_ID")
        if not raw:
            return
        try:
            cluster_id = int(raw)
        except ValueError:
            self.logger.warning("SCRAW_CLUSTER_ID=%r not an int; skipping egress registration", raw)
            return
        from sqlalchemy.orm import sessionmaker
        from fd_open_data_mcp.proxy.seed import register_cluster_egress
        eng = create_engine(self.db_url, connect_args={"connect_timeout": 15})
        session = sessionmaker(bind=eng)()
        try:
            action = register_cluster_egress(session, cluster_id)
            session.commit()
            self.logger.info("egress registered for cluster_id=%d (%s)", cluster_id, action)
        except Exception as e:  # noqa: BLE001 - egress registration must not break the crawl
            self.logger.warning("egress registration failed (non-fatal): %s", e)
            session.rollback()
        finally:
            session.close()

    def closed(self, reason):
        """Drop this run's scheduler queue on a normal close.

        With per-job queue keys (fix-shared-redis-queue) a killed Job's
        leftovers would otherwise sit in redis forever; runs are never
        resumed per-request (the expander relaunches the chunk fresh), so
        the key has no second life. Best-effort: never break the close.
        """
        # Say what the per-run stop-loss gave up on BEFORE the early return
        # below: a run that abandoned 40 entities must not read like a clean
        # run, and an unset SCRAW_JOB_REF is exactly the case where nobody
        # would otherwise see it (see scraw_fd_open_data_mcp.cell_budget).
        try:
            from scraw_fd_open_data_mcp import cell_budget as _budget

            _cells = _budget.summary()
        except Exception:  # noqa: BLE001 - reporting must never break the close
            _cells = None
        if _cells:
            if _cells["cells_abandoned"]:
                self.logger.warning(
                    "ABANDONED %d cell(s) across %d (concept, entity) pair(s) "
                    "— budget %d, reason no_candidate_has_data; these cells were NOT fetched",
                    _cells["cells_abandoned"], _cells["pairs_abandoned"],
                    _cells["budget"],
                )
                for _p in _cells["pairs"][:20]:
                    self.logger.warning(
                        "  abandoned concept=%s entity=%s/%s cells=%d attempted=%d endpoints=%s",
                        _p["concept_id"], _p["entity_type"], _p["entity_id"],
                        _p["cells_abandoned"], _p["cells_attempted"],
                        ",".join(_p["endpoints_tried"]) or "-",
                    )
                if len(_cells["pairs"]) > 20:
                    self.logger.warning("  …and %d more pair(s)",
                                        len(_cells["pairs"]) - 20)
            elif _cells["max_cells_per_pair"] < _cells["budget"]:
                # The budget counts consecutive failures of ONE pair, so a run
                # whose largest pair planned fewer cells than the budget could
                # not have abandoned anything whatever the upstreams did. Saying
                # the same "nothing abandoned" there reads as "every pair had
                # data", which is a different (and unverified) claim — measured
                # 2026-11-16 on a series policy: one cell per pair, three retries,
                # streak ceiling 3 against a budget of 12.
                self.logger.info(
                    "cell budget could not fire: largest pair planned %d cell(s), "
                    "budget %d — nothing abandoned because the budget was out of "
                    "reach this run, not because every pair had data",
                    _cells["max_cells_per_pair"], _cells["budget"],
                )
            else:
                self.logger.info("cell budget: nothing abandoned (budget %d)",
                                 _cells["budget"])
        job = os.environ.get("SCRAW_JOB_REF")
        self.logger.info(
            "run requests_emitted=%d upstream_attempts=%d (gap = failover capacity used)",
            getattr(self, "requests_emitted", 0), getattr(self, "upstream_attempts", 0))
        if _cells and job:
            # Ledger side of the same fact (surface-abandoned-cells-on-run-row):
            # without it a fully abandoned run (attempted=0, new=0, Job succeeded)
            # reads as `zero_yield` — "fetched but stored nothing" — which has the
            # opposite remedy. Written unconditionally, zero included: the summary
            # is in hand either way, and a NULL column otherwise conflates "old
            # executor did not report" with "new executor, nothing abandoned" —
            # the common case being the unreadable one (record-zero-abandoned).
            # Guarded by run_ledger: a missing column (DB older than migration
            # 0025) or an unreachable ledger only warns.
            from scraw_fd_open_data_mcp.run_ledger import record_abandoned

            record_abandoned(
                self.settings.get("FD_OPEN_DATA_MCP_DATABASE_URL"), job,
                _cells["cells_abandoned"],
            )
        if not job:
            return
        try:
            import redis as _redis
            r = _redis.from_url(self.settings.get("REDIS_URL"))
            r.delete(f"{self.name}:requests:{job}")
        except Exception:  # noqa: BLE001 - cleanup is best-effort
            self.logger.warning("queue cleanup failed (non-fatal)", exc_info=True)

    def _clear_stale_dupefilter(self) -> None:
        """Clear this spider's dupefilter set on startup.

        ``SCHEDULER_PERSIST=True`` (template-mandated for pause/resume) leaves
        fingerprints in Redis after a Job ends. A subsequent cron-fired Job is a
        FRESH crawl (not a resume), but scrapy-redis reuses the persisted set,
        so every request is judged a duplicate and filtered - the crawl yields
        zero items. Clearing on startup restores each Job to a clean state.

        Pause/resume is unaffected: a resumed spider does not re-run
        ``start_requests`` (scrapy-redis requeues the persisted requests list),
        so this never fires mid-resume.
        """
        try:
            import redis as _redis
            url = self.settings.get("REDIS_URL")
            if not url:
                return
            r = _redis.from_url(url)
            key = f"{self.name}:dupefilter"
            n = r.delete(key)
            if n:
                self.logger.info("cleared %d stale dupefilter fingerprints (%s)", n, key)
        except Exception as e:  # noqa: BLE001 - never break the crawl
            self.logger.warning("dupefilter clear failed (non-fatal): %s", e)

    def start_requests(self):
        self._register_egress()
        self._clear_stale_dupefilter()
        scope = self.plan["entity_scope"]
        date_range = self.plan["date_range"]
        mode = self.plan.get("mode", "per_date")
        self.logger.info("start_requests: db_url=%s concepts=%d mode=%s",
                         self.db_url, len(self.plan["wanted_concepts"]), mode)
        for pc in self.plan["wanted_concepts"]:
            # ponytail: expand dates per concept — a yearly concept over a year
            # range is ONE fetch, not 365 daily duplicates of the same statement.
            if mode == "series":
                # series mode: one fetch per (concept, entity) with NO date param —
                # the handler calls the bulk_history endpoint for the full range and
                # the pipeline explodes the returned frame (design D6).
                dates = [None]
            else:
                dates = _expand_dates(date_range, pc.get("frequency", "daily"))
            # plan carries the canonical granularity tag; fall back to frequency-derived
            # for hand-edited plans that predate the field
            gran = pc.get("granularity") or _granularity(pc.get("frequency"))
            self.logger.info("  concept=%s freq=%s granularity=%s -> %d dates",
                             pc.get("code"), pc.get("frequency"), gran, len(dates))
            # D6 snapshot-first: a bulk_snapshot source returns the FULL entity
            # cross-section in one call — emit ONE request per date (the parse
            # callback expands the frame to per-entity items), instead of one
            # request per (entity, date). ~1/1000th the requests for the same data.
            snap_rs = next((rs for rs in pc["ranked_sources"] if rs.get("bulk_snapshot")), None)
            # The handler reads the failover chain from the request meta
            # (fetch_handler.download_request: `chain = m.get("ranked_sources") or [single]`).
            # Without it the chain collapses to whichever source this request was
            # built for, so an endpoint that is unreachable from this egress
            # (push2his.eastmoney.com is blocked from the Mac) fails the cell
            # instead of failing over to the ranked alternative. Key names are the
            # handler's: the plan says `function_command`, the handler wants `command`.
            chain = [
                {"source": rs["source"], "command": rs["function_command"],
                 "column_name": rs["column_name"], "function_id": rs.get("function_id")}
                for rs in pc["ranked_sources"]
            ]
            if snap_rs is not None:
                snap_i = pc["ranked_sources"].index(snap_rs)
                for date in dates:
                    meta = {
                        "source": snap_rs["source"], "command": snap_rs["function_command"],
                        "identifier": None, "date": date,
                        "column": snap_rs["column_name"],
                        "function_id": snap_rs.get("function_id"),
                        "concept_id": pc["concept_id"], "entity_type": pc["entity_type"],
                        "entity_id": None, "unit": pc.get("unit") or "",
                        "granularity": gran,
                        "snapshot": True,
                        "ranked_sources": _rotate_chain(chain, snap_i),
                    }
                    url = _fetch_url(snap_rs["source"], snap_rs["function_command"], meta)
                    self.requests_emitted += 1
                    yield scrapy.Request(url, callback=self.parse, meta=meta, dont_filter=False)
                continue
            for i, rs in enumerate(pc["ranked_sources"]):
                ents = _entities(self.db_url, rs["source"], scope)
                self.logger.info("    source=%s -> %d entities", rs["source"], len(ents))
                for entity_id, identifier in ents:
                    for date in dates:
                        meta = {
                            "source": rs["source"], "command": rs["function_command"],
                            "identifier": identifier, "date": date, "column": rs["column_name"],
                            "function_id": rs.get("function_id"),
                            "concept_id": pc["concept_id"], "entity_type": pc["entity_type"],
                            "entity_id": entity_id, "unit": pc.get("unit") or "",
                            "granularity": gran,
                            "ranked_sources": _rotate_chain(chain, i),
                        }
                        if mode == "series":
                            # the handler/pipeline clamp to the plan's range
                            meta["start"], meta["end"] = date_range["start"], date_range["end"]
                        url = _fetch_url(rs["source"], rs["function_command"], meta)
                        self.requests_emitted += 1
                        yield scrapy.Request(url, callback=self.parse, meta=meta, dont_filter=False)

    def parse(self, response):
        if response.status != 200:
            return
        value = response.text
        if value == "":
            return
        answering = self._answering_source(response)
        if response.meta.get("snapshot"):
            # D6: body is the full cross-section as {identifier: value} — expand
            # to one item per entity IN THE PLAN'S SCOPE (local filtering; the
            # adapter already extracted the column for every entity in the frame).
            frame = json.loads(value)
            m = dict(response.meta)
            m["source"] = answering  # row provenance = the source that answered
            scope = self.plan["entity_scope"]
            ents = _entities(self.db_url, m["source"], scope)
            n_kept = 0
            for entity_id, identifier in ents:
                if identifier not in frame:
                    continue  # entity not in this snapshot — no data for the date
                for item in _snapshot_items(m, entity_id, identifier, frame[identifier]):
                    yield item
                    n_kept += 1
            self.logger.info("snapshot %s/%s: %d frame rows -> %d in-scope items",
                             m["source"], m["command"], len(frame), n_kept)
            return
        if response.meta["date"] is None:
            # series mode: body is the full {'YYYY-MM-DD': value} frame as JSON —
            # hand it to the pipeline as ONE item; the pipeline explodes + clamps it.
            yield {
                "concept_id": response.meta["concept_id"],
                "entity_type": response.meta["entity_type"],
                "entity_id": response.meta["entity_id"],
                "unit": response.meta["unit"],
                "source_used": answering,
                "granularity": response.meta.get("granularity", "day"),
                "series": json.loads(value),
                "start": response.meta.get("start"),
                "end": response.meta.get("end"),
            }
            return
        yield {
            "concept_id": response.meta["concept_id"],
            "entity_type": response.meta["entity_type"],
            "entity_id": response.meta["entity_id"],
            "date": response.meta["date"],
            "value": value,
            "unit": response.meta["unit"],
            "source_used": answering,
            "granularity": response.meta.get("granularity", "day"),
        }

    def _answering_source(self, response) -> str:
        """Source that actually answered (handler sets x-fd-source on success);
        fall back to the request's intended source and say so."""
        hdr = getattr(response, "headers", {}).get(b"x-fd-source")
        if hdr:
            return hdr.decode() if isinstance(hdr, bytes) else str(hdr)
        self.logger.warning(
            "response for concept=%s carries no x-fd-source; recording intended source %s",
            response.meta.get("concept_id"), response.meta.get("source"))
        return response.meta["source"]


def _rotate_chain(chain: list[dict], i: int) -> list[dict]:
    """Put candidate ``i`` first so a per-source request evaluates its own
    command before failing over; the rest keep their ranked order."""
    return chain[i:] + chain[:i]


def _fetch_url(source, command, params):
    qs = urllib.parse.urlencode({k: str(v) for k, v in params.items() if v is not None})
    return f"fetch://{source}/{urllib.parse.quote(command)}?{qs}"


def _snapshot_items(meta: dict, entity_id: int, identifier: str, value) -> list[dict]:
    """One per-date observation item per (entity, value) from a snapshot frame.

    A rank-frame snapshot has no date axis — every value is as-of the crawl
    date — so the observation lands on the requested date (the run's date),
    giving the upsert's (…, date, granularity) key a stable, dedupable slot.
    A None/empty date (shouldn't happen in snapshot mode) yields no items.
    """
    date = meta.get("date")
    if not date or value is None:
        return []
    return [{
        "concept_id": meta["concept_id"],
        "entity_type": meta["entity_type"],
        "entity_id": entity_id,
        "date": date,
        "value": value,
        "unit": meta.get("unit") or "",
        "source_used": meta["source"],
        "granularity": meta.get("granularity", "day"),
    }]


def _granularity(frequency: str | None) -> str:
    """Concept frequency -> observation granularity tag (day|month|year).

    The observation unique key is (concept, entity, date, granularity) — the tag
    must travel with every item so a monthly 2024-06-01 and a daily 2024-06-01 land
    in distinct rows instead of silently colliding (fix-observation-time-granularity).
    """
    if frequency == "yearly":
        return "year"
    if frequency == "monthly":
        return "month"
    return "day"  # daily/weekly/None


def _expand_dates(date_range: dict, frequency: str = "daily") -> list[str]:
    """Expand a date range to the fetch dates for a concept's cadence.

    yearly  -> one Dec-31 per year (annual statements are fetched once per year)
    monthly -> first day of each month
    daily   -> every day (default; price/volume concepts)
    """
    start = dt.date.fromisoformat(date_range["start"])
    end = dt.date.fromisoformat(date_range["end"])
    if end < start:
        start, end = end, start

    if frequency == "yearly":
        return [f"{y}-12-31" for y in range(start.year, end.year + 1)]
    if frequency == "monthly":
        out, cur = [], start.replace(day=1)
        while cur <= end:
            out.append(cur.isoformat())
            cur = (cur.replace(day=1) + dt.timedelta(days=32)).replace(day=1)
        return out
    # daily
    out, cur = [], start
    while cur <= end:
        out.append(cur.isoformat())
        cur += dt.timedelta(days=1)
    return out


def _entities(db_url: str, source: str, scope: dict):
    """Return (entity_id, identifier) pairs for entities with an identifier for `source`.

    If the scope carries explicit ``entity_ids``, filter to those (a lazy plan's explicit
    scope); otherwise expand to all entities of the type (a filter/all scope).

    Portable across the Postgres fleet target and the sqlite supervised trial (design
    D3): connect_timeout is a psycopg2-only kwarg, and the id filter uses an expanding
    IN rather than Postgres' ``ANY(array)``.
    """
    if not db_url:
        return []
    connect_args = {"connect_timeout": 15} if db_url.startswith("postgres") else {}
    eng = create_engine(db_url, connect_args=connect_args)
    ids = scope.get("entity_ids")
    with eng.connect() as c:
        if ids:
            stmt = text("""
                SELECT entity_id, identifier FROM entity_source_identifiers
                WHERE source=:s AND entity_type=:et AND entity_id IN :ids
            """).bindparams(bindparam("ids", expanding=True))
            rows = c.execute(stmt, {
                "s": source, "et": scope["entity_type"], "ids": ids,
            }).fetchall()
        else:
            rows = c.execute(text("""
                SELECT entity_id, identifier FROM entity_source_identifiers
                WHERE source=:s AND entity_type=:et
            """), {"s": source, "et": scope["entity_type"]}).fetchall()
    return [(r[0], r[1]) for r in rows]
