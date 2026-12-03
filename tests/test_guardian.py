import random
import re
from pathlib import Path

from coldchain import fleet, mock, rules

SQL = Path(__file__).resolve().parent.parent / "sql"


def _decisions():
    out = {}
    for w, _states, decisions in mock.shift():
        for d in decisions:
            out.setdefault(d["truck_id"], []).append((w, d["decision"]))
    return out


def test_quiet_training_period():
    """ML_DETECT_ANOMALIES needs 12 quiet windows; no truck needs attention before window 12."""
    for w, states, _ in mock.shift():
        if w >= 12:
            break
        assert not any(s["needs_attention"] for s in states), w


def test_only_scripted_trucks_get_decisions():
    assert set(_decisions()) == {"TRK-01", "TRK-03", "TRK-05"}


def test_door_open_gives_inspect():
    calls = dict(_decisions()["TRK-03"])
    assert calls[18] == "INSPECT" and calls[19] == "INSPECT"


def test_compressor_failure_far_from_destination_gives_divert():
    calls = dict(_decisions()["TRK-01"])
    assert calls[fleet.FAIL_WINDOW] == "DIVERT TO HUB"
    assert all(calls[w] == "DIVERT TO HUB" for w in range(fleet.FAIL_WINDOW, fleet.HUB_ARRIVAL_WINDOW))
    assert calls[fleet.HUB_ARRIVAL_WINDOW] == "INSPECT"  # at the hub, on backup cooling


def test_weak_compressor_near_destination_gives_continue():
    calls = dict(_decisions()["TRK-05"])
    assert calls[fleet.WEAK_WINDOW] == "CONTINUE"
    assert "DIVERT TO HUB" not in calls.values()


def test_divert_numbers_match_the_rule():
    t = fleet.BY_ID["TRK-01"]
    r = fleet.reading(t, fleet.FAIL_WINDOW, random.Random(1))
    assert r["eta_destination_min"] > t.max_excursion_min > r["eta_hub_min"]
    t5 = fleet.BY_ID["TRK-05"]
    r5 = fleet.reading(t5, fleet.WEAK_WINDOW, random.Random(1))
    assert r5["eta_destination_min"] < t5.max_excursion_min


def test_readings_match_the_table_columns():
    cols = re.findall(r"^\s*`(\w+)` ", (SQL / "01-truck-readings.sql").read_text(), re.M)
    r = fleet.reading(fleet.FLEET[0], 0)
    assert set(cols) == set(r) | {"event_time"}


def test_agent_prompt_has_no_apostrophe():
    text = (SQL / "03-create-agent.sql").read_text()
    prompt = text.split("USING PROMPT '", 1)[1].rsplit("'\nWITH", 1)[0]
    assert "'" not in prompt


def test_rules_and_sql_use_the_same_cooling_threshold():
    assert f"compressor_amps < {rules.COOLING_FAULT_AMPS}" in (SQL / "02-truck-state.sql").read_text()


def test_dashboard_store_counts_saved_value_once():
    from coldchain.dashboard import Store

    s = Store()
    d = {"truck_id": "TRK-01", "customer": "X", "cargo_value_inr": 100.0, "decision": "DIVERT TO HUB", "situation": "a"}
    s.put_decision(d)
    s.put_decision({**d, "situation": "b"})
    assert s.saved_inr == 100.0
    assert len(s.snapshot()["decisions"]) == 1  # same truck and decision: updated in place
    assert s.snapshot()["decisions"][0]["situation"] == "b"
    s.put_decision({**d, "decision": "INSPECT"})
    assert len(s.snapshot()["decisions"]) == 2 and s.total_decisions == 3


class FakeFlink:
    """Stands in for the Flink REST API: records statements and remembers names."""

    def __init__(self, existing=None):
        self.sent, self.deleted, self.existing = [], [], dict(existing or {})

    def get(self, name):
        phase = self.existing.get(name)
        return {"status": {"phase": phase}} if phase else None

    def submit(self, sql, name):
        self.sent.append((name, sql))
        self.existing[name] = "COMPLETED"

        class R:
            status_code = 200
            text = ""

        return R()

    def wait(self, name):
        return {"status": {"phase": "COMPLETED"}}

    def delete(self, name):
        self.deleted.append(name)
        self.existing.pop(name, None)
        return True


def test_setup_keeps_the_prompt_divider():
    from coldchain import setup_flink

    f = FakeFlink()
    assert setup_flink.run_file(f, SQL / "03-create-agent.sql")
    sql = f.sent[0][1]
    assert sql.startswith("CREATE AGENT") and "\n---\n" in sql


def test_setup_is_safe_to_run_twice():
    from coldchain import setup_flink

    f = FakeFlink()
    for _ in range(2):
        for path in sorted(SQL.glob("*.sql")):
            assert setup_flink.run_file(f, path)
    assert len(f.sent) == len(list(SQL.glob("*.sql")))  # second run submits nothing


def test_setup_reruns_a_failed_statement():
    from coldchain import setup_flink

    path = SQL / "02-truck-state.sql"
    f = FakeFlink({setup_flink.statement_name(path): "FAILED"})
    assert setup_flink.run_file(f, path)
    assert f.deleted == [setup_flink.statement_name(path)] and len(f.sent) == 1


def test_model_is_created_before_the_agent():
    files = [p.name for p in sorted(SQL.glob("*.sql"))]
    assert files[0] == "00-model.sql"
    model = re.search(r"CREATE MODEL IF NOT EXISTS `(\w+)`", (SQL / "00-model.sql").read_text()).group(1)
    assert f"USING MODEL `{model}`" in (SQL / "03-create-agent.sql").read_text()


def test_settings_from_env_vars(monkeypatch, tmp_path):
    from coldchain import creds

    monkeypatch.setattr(creds, "ROOT", tmp_path)
    monkeypatch.setattr(creds, "QUICKSTART_CARD", tmp_path / "missing.env")
    monkeypatch.delenv("CC_ENV_FILE", raising=False)
    for k, v in _settings().items():
        monkeypatch.setenv(f"CC_{k}", v)
    s = creds.load()
    assert s["KAFKA_API_KEY"] == "v-KAFKA_API_KEY" and s["_source"] == "environment variables"


def test_settings_accept_the_quickstart_card(monkeypatch, tmp_path):
    from coldchain import creds

    card = tmp_path / "card.env"
    card.write_text("".join(f"F1_{k}={v.replace('v-', 'c-')}\n" for k, v in _settings().items()))
    for k in creds.KEYS:
        monkeypatch.delenv(f"CC_{k}", raising=False)
    s = creds.load(str(card))
    assert s["COMPUTE_POOL_ID"] == "c-COMPUTE_POOL_ID"


def test_missing_settings_name_every_key(monkeypatch, tmp_path, capsys):
    import pytest

    from coldchain import creds

    monkeypatch.setattr(creds, "ROOT", tmp_path)
    monkeypatch.setattr(creds, "QUICKSTART_CARD", tmp_path / "missing.env")
    monkeypatch.delenv("CC_ENV_FILE", raising=False)
    for k in creds.KEYS:
        monkeypatch.delenv(f"CC_{k}", raising=False)
    with pytest.raises(SystemExit) as e:
        creds.load()
    assert all(f"CC_{k}" in str(e.value) for k in creds.KEYS)


def test_env_example_lists_every_setting():
    text = (SQL.parent / ".env.example").read_text()
    from coldchain import creds

    assert all(f"CC_{k}=" in text for k in creds.KEYS)


def test_model_setting_is_filled_in():
    from coldchain import setup_flink

    f = FakeFlink()
    assert setup_flink.run_file(f, SQL / "00-model.sql", {"MODEL": "vendor.model-1"})
    assert "'confluent.model' = 'vendor.model-1'" in f.sent[0][1] and "${" not in f.sent[0][1]


def test_model_setting_cannot_change_the_sql():
    import pytest

    from coldchain import setup_flink

    for bad in ["x', 'task' = 'y", "a b", "", "m;DROP TABLE t"]:
        with pytest.raises(SystemExit):
            setup_flink.fill("'${CC_MODEL}'", {"MODEL": bad})


def _settings(**over):
    from coldchain import creds

    s = {k: f"v-{k}" for k in creds.KEYS}
    s.update(FLINK_REST_ENDPOINT="https://flink.example", SCHEMA_REGISTRY_URL="https://sr.example")
    s.update(over)
    return s


def test_secrets_cannot_be_put_into_sql():
    import pytest

    from coldchain import setup_flink

    with pytest.raises(SystemExit) as e:
        setup_flink.fill("'${CC_FLINK_API_SECRET}'", {"FLINK_API_SECRET": "abc"})
    assert "abc" not in str(e.value)


def test_endpoints_must_use_https(monkeypatch, tmp_path):
    import pytest

    from coldchain import creds

    monkeypatch.setattr(creds, "ROOT", tmp_path)
    monkeypatch.setattr(creds, "QUICKSTART_CARD", tmp_path / "missing.env")
    monkeypatch.delenv("CC_ENV_FILE", raising=False)
    for k, v in _settings(FLINK_REST_ENDPOINT="http://flink.example").items():
        monkeypatch.setenv(f"CC_{k}", v)
    with pytest.raises(SystemExit) as e:
        creds.load()
    assert "https" in str(e.value)


def test_pagination_stays_on_the_api_host():
    import pytest

    from coldchain import setup_flink

    f = setup_flink.Flink(_settings(ORGANIZATION_ID="o", ENVIRONMENT_ID="e"))
    assert f._next({"metadata": {"next": "https://flink.example/sql/v1/x?page=2"}})
    with pytest.raises(RuntimeError):
        f._next({"metadata": {"next": "https://evil.example/steal"}})


def test_dashboard_rejects_other_hosts_and_sends_headers():
    import threading
    import urllib.error
    import urllib.request
    from http.server import ThreadingHTTPServer

    from coldchain.dashboard import Store, make_handler

    srv = ThreadingHTTPServer(("127.0.0.1", 0), make_handler(Store()))
    threading.Thread(target=srv.serve_forever, daemon=True).start()
    port = srv.server_address[1]
    try:
        ok = urllib.request.urlopen(f"http://127.0.0.1:{port}/api/state", timeout=5)
        assert ok.headers["X-Content-Type-Options"] == "nosniff"
        assert "frame-ancestors 'none'" in ok.headers["Content-Security-Policy"]
        bad = urllib.request.Request(f"http://127.0.0.1:{port}/api/state", headers={"Host": "attacker.example"})
        try:
            urllib.request.urlopen(bad, timeout=5)
            raise AssertionError("expected 403")
        except urllib.error.HTTPError as e:
            assert e.code == 403
        traversal = urllib.request.Request(f"http://127.0.0.1:{port}/../pyproject.toml")
        try:
            urllib.request.urlopen(traversal, timeout=5)
            raise AssertionError("expected 404")
        except urllib.error.HTTPError as e:
            assert e.code == 404
    finally:
        srv.shutdown()
