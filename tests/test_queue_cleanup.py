"""Resume safety: queue and dupefilter survive an abnormal close.

Old behaviour deleted the per-job request queue on EVERY close (SIGTERM /
deadline included) and cleared the shared dupefilter at startup, so an
interrupted run could only restart from scratch.
"""
from __future__ import annotations

import importlib
import json

import pytest
from scrapy.settings import Settings


def _spider(tmp_path):
    from scraw_fd_open_data_mcp.spiders.concept_crawl_spider import ConceptCrawlSpider

    plan = {
        "version": "1", "mode": "series",
        "wanted_concepts": [], "entity_scope": {"entity_type": "fund", "entity_ids": [1]},
        "date_range": {"start": "2024-01-01", "end": "2024-01-02", "frequency": "daily"},
        "unroutable": [], "unmapped": [],
    }
    p = tmp_path / "plan.json"
    p.write_text(json.dumps(plan))
    sp = ConceptCrawlSpider(plan=str(p))
    sp.settings = Settings({
        "REDIS_URL": "redis://unused",
        "FD_OPEN_DATA_MCP_DATABASE_URL": None,
    })
    return sp


class _FakeRedis:
    def __init__(self):
        self.deleted = []

    def delete(self, key):
        self.deleted.append(key)
        return 1


@pytest.fixture()
def fake_redis(monkeypatch):
    r = _FakeRedis()
    import redis
    monkeypatch.setattr(redis, "from_url", lambda url: r)
    return r


def test_interrupted_close_keeps_the_queue(tmp_path, fake_redis, monkeypatch):
    monkeypatch.setenv("SCRAW_JOB_REF", "cheap9/crawl-policy-1-42")
    sp = _spider(tmp_path)
    sp.closed("shutdown")
    assert fake_redis.deleted == [], "interrupted run must keep its queue for resume"


def test_finished_close_drops_the_queue(tmp_path, fake_redis, monkeypatch):
    monkeypatch.setenv("SCRAW_JOB_REF", "cheap9/crawl-policy-1-42")
    sp = _spider(tmp_path)
    sp.closed("finished")
    assert fake_redis.deleted == ["concept_crawl:requests:cheap9/crawl-policy-1-42"]


def test_dupefilter_is_namespaced_per_job(monkeypatch):
    """A resume keeps its fingerprints; two jobs never share one set."""
    import scraw_fd_open_data_mcp.settings as settings

    monkeypatch.setenv("SCRAW_JOB_REF", "cheap9/job-a")
    importlib.reload(settings)
    a = settings.SCHEDULER_DUPEFILTER_KEY
    monkeypatch.setenv("SCRAW_JOB_REF", "cheap9/job-b")
    importlib.reload(settings)
    b = settings.SCHEDULER_DUPEFILTER_KEY
    assert a != b
    assert "job-a" in a and "job-b" in b
    # restore the module to the ambient environment for later tests
    monkeypatch.delenv("SCRAW_JOB_REF", raising=False)
    importlib.reload(settings)
