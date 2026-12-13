"""Offline tests for the launcher secret bootstrap (plan 0.2)."""

import os

import run_pipeline


class _FakeSecrets:
    def __init__(self, vals):
        self.vals = vals
        self.calls = []

    def get(self, scope, key):
        self.calls.append((scope, key))
        return self.vals.get((scope, key))


class _FakeDBUtils:
    def __init__(self, vals):
        self.secrets = _FakeSecrets(vals)


def test_bootstrap_sets_env(monkeypatch):
    monkeypatch.delenv("SEC_USER_AGENT", raising=False)
    monkeypatch.delenv("motherduck_token", raising=False)
    db = _FakeDBUtils({("sec", "user_agent"): "ua@example.com", ("md", "writer_token"): "tok"})
    wired = run_pipeline._bootstrap_secrets(db)
    assert os.environ["SEC_USER_AGENT"] == "ua@example.com"
    assert os.environ["motherduck_token"] == "tok"
    assert wired == {"SEC_USER_AGENT": "sec/user_agent", "motherduck_token": "md/writer_token"}


def test_bootstrap_respects_existing_env(monkeypatch):
    monkeypatch.setenv("SEC_USER_AGENT", "preset")
    monkeypatch.delenv("motherduck_token", raising=False)
    db = _FakeDBUtils({("sec", "user_agent"): "other", ("md", "writer_token"): "tok"})
    run_pipeline._bootstrap_secrets(db)
    assert os.environ["SEC_USER_AGENT"] == "preset"
    assert ("sec", "user_agent") not in db.secrets.calls


def test_bootstrap_noop_outside_databricks(monkeypatch):
    monkeypatch.delenv("SEC_USER_AGENT", raising=False)
    assert run_pipeline._bootstrap_secrets(None) == {}
