
# --- series start=None clamp (tencent-crawl-fleet-expansion leftover) ---

def test_extract_series_none_start_clamped():
    import pandas as pd
    from scraw_fd_open_data_mcp.fetch_handler import _extract_series

    class A:
        def extract_series(self, result, column, start, end):
            assert isinstance(start, str)  # must never receive None
            return {"2026-01-01": 1.0}

    out = _extract_series(A(), pd.DataFrame(), "c", None, "2026-12-31")
    assert out == {"2026-01-01": 1.0}


# --- empty (204) vs failure (503) budget accounting ------------------------
import pytest


class _Spider:
    class logger:
        @staticmethod
        def warning(*args, **kwargs):
            pass

        @staticmethod
        def info(*args, **kwargs):
            pass


class _Adapter:
    def build_params(self, *a, **k):
        return {}

    def extract_value(self, result, column, date, identifier=None):
        return None  # source answered, but no value for this date


def _handler_and_request(date="2020-01-02"):
    from scrapy.http import Request
    from scraw_fd_open_data_mcp.fetch_handler import FetchHandler

    class _Settings:
        def get(self, *a, **k):
            return None

        def getint(self, name, default=0):
            return default

        def getbool(self, *a, **k):
            return False

    meta = {
        "identifier": "X", "date": date, "column": "c",
        "concept_id": 384, "entity_type": "fund", "entity_id": 9831,
        "source": "s", "command": "cmd",
        "ranked_sources": [{"source": "s", "command": "cmd",
                            "column_name": "c", "function_id": 1}],
    }
    return FetchHandler(_Settings(), crawler=None), Request("fetch://s/cmd", meta=meta)


@pytest.fixture(autouse=True)
def _clean_budget():
    from scraw_fd_open_data_mcp import cell_budget
    cell_budget.reset()
    yield
    cell_budget.reset()


def _patch(monkeypatch, *, empty=True):
    import fd_open_data_mcp.adapters as adapters
    import fd_open_data_mcp.db as fdb
    import fd_open_data_mcp.fetch.instrumentation as inst

    monkeypatch.setattr(adapters, "adapter_for", lambda *a, **k: _Adapter())
    # no DB: suppression/demotion must be skipped, not exercised
    monkeypatch.setattr(fdb, "get_database", lambda: (_ for _ in ()).throw(RuntimeError("no db")))

    def _fetch(*a, **k):
        if empty:
            return object()
        raise inst.FetchError("upstream 503")
    monkeypatch.setattr(inst, "instrumented_fetch", _fetch)


def test_empty_cells_do_not_exhaust_the_budget(monkeypatch):
    """12 empty dates (pre-listing) then a real date must still be worked.

    Old handler called note_exhausted() for both empty and failed, so the 12th
    empty date abandoned the pair and the later real data was never fetched.
    """
    from scraw_fd_open_data_mcp import cell_budget
    monkeypatch.setenv(cell_budget.BUDGET_ENV, "12")
    _patch(monkeypatch, empty=True)
    handler, _ = _handler_and_request()

    for day in range(1, 13):
        handler, req = _handler_and_request(date=f"2020-01-{day:02d}")
        resp = handler.download_request(req, _Spider())
        assert resp.status == 204
        assert cell_budget.is_abandoned((384, "fund", 9831)) is False, (
            f"pair abandoned after {day} empty cells")

    assert cell_budget.summary()["cells_empty"] == 12
    assert cell_budget.summary()["cells_failed"] == 0


def test_all_candidates_error_is_a_failure_and_abandons_at_budget(monkeypatch):
    from scraw_fd_open_data_mcp import cell_budget
    monkeypatch.setenv(cell_budget.BUDGET_ENV, "2")
    _patch(monkeypatch, empty=False)
    for day in (1, 2):
        handler, req = _handler_and_request(date=f"2021-01-{day:02d}")
        resp = handler.download_request(req, _Spider())
        assert resp.status == 503
    assert cell_budget.is_abandoned((384, "fund", 9831)) is True
    assert cell_budget.summary()["cells_failed"] == 2


def test_retry_of_the_same_cell_counts_once(monkeypatch):
    """Scrapy re-enters the handler for the same request on retry; the budget
    must not see one flaky cell as several failures."""
    from scraw_fd_open_data_mcp import cell_budget
    monkeypatch.setenv(cell_budget.BUDGET_ENV, "2")
    _patch(monkeypatch, empty=False)

    handler, req = _handler_and_request(date="2021-02-01")
    for _ in range(3):  # 1 try + 2 retries, same cell
        handler.download_request(req, _Spider())
    assert cell_budget.summary()["cells_failed"] == 1
    assert cell_budget.is_abandoned((384, "fund", 9831)) is False

    handler, req = _handler_and_request(date="2021-02-02")
    handler.download_request(req, _Spider())
    assert cell_budget.summary()["cells_failed"] == 2
    assert cell_budget.is_abandoned((384, "fund", 9831)) is True

