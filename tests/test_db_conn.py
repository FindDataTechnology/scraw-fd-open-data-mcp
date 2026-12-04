"""The raw PG write path must always release its connection (and roll back).

An exception used to skip cur.close()/conn.close(), leaking a pooled
connection per failed flush until the pool was exhausted.
"""
from __future__ import annotations

import pytest

import scraw_fd_open_data_mcp.db as db


class _Cursor:
    def __init__(self, log):
        self.log = log

    def close(self):
        self.log.append("cur.close")


class _Conn:
    def __init__(self, log, cursor_raises=False):
        self.log = log
        self.cursor_raises = cursor_raises

    def cursor(self):
        if self.cursor_raises:
            raise RuntimeError("cursor failed")
        return _Cursor(self.log)

    def commit(self):
        self.log.append("commit")

    def rollback(self):
        self.log.append("rollback")

    def close(self):
        self.log.append("conn.close")


class _Dialect:
    name = "postgresql"


class _Engine:
    def __init__(self, conn):
        self._conn = conn
        self.dialect = _Dialect()

    def raw_connection(self):
        return self._conn


def _row(i=0):
    return {"concept_id": 1, "entity_type": "stock", "entity_id": i,
            "date": "2026-01-01", "value": i, "unit": "", "source_used": "s"}


def test_execute_error_rolls_back_and_closes(monkeypatch):
    log = []
    monkeypatch.setattr(db, "_engine", lambda: _Engine(_Conn(log)))

    import psycopg2.extras as extras

    def boom(*a, **k):
        raise RuntimeError("constraint violation")

    monkeypatch.setattr(extras, "execute_values", boom)
    with pytest.raises(RuntimeError):
        db.write_observations([_row()])
    assert log == ["rollback", "cur.close", "conn.close"]


def test_cursor_error_still_closes_the_connection(monkeypatch):
    log = []
    monkeypatch.setattr(db, "_engine", lambda: _Engine(_Conn(log, cursor_raises=True)))
    with pytest.raises(RuntimeError):
        db.write_observations([_row()])
    assert "conn.close" in log


def test_success_commits_and_closes(monkeypatch):
    log = []
    monkeypatch.setattr(db, "_engine", lambda: _Engine(_Conn(log)))

    import psycopg2.extras as extras
    monkeypatch.setattr(extras, "execute_values", lambda *a, **k: [1, 2])

    assert db.write_observations([_row(0), _row(1)]) == (2, 2)
    assert log == ["commit", "cur.close", "conn.close"]
