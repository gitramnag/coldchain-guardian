"""Deploy, check and remove the Cold-Chain Guardian Flink objects in Confluent Cloud.

  uv run cc-setup --check         # test the settings: Flink, Schema Registry and Kafka
  uv run cc-setup                 # run sql/00..04 in order (safe to run again)
  uv run cc-setup --only 03 04    # run some files only
  uv run cc-setup --query "SELECT * FROM shipment_decisions"   # print up to 10 rows
  uv run cc-teardown              # stop the statements and drop the tables and the agent

It uses the Flink Statements REST API, so you do not paste SQL into the Console.
Settings come from .env or environment variables (see coldchain/creds.py and .env.example).
"""

from __future__ import annotations

import argparse
import re
import sys
import time
from pathlib import Path
from urllib.parse import urlparse

import requests

from coldchain import creds

SQL_DIR = Path(__file__).resolve().parent.parent / "sql"
TERMINAL = {"COMPLETED", "FAILED", "STOPPED"}
PREFIX = "coldchain-"
TABLES_TO_DROP = ("shipment_decisions", "truck_state", "truck_readings")
AGENT = "coldchain_guardian_agent"


def utf8_console() -> None:
    """Windows consoles default to cp1252; never crash on a character in a server message."""
    for stream in (sys.stdout, sys.stderr):
        try:
            stream.reconfigure(encoding="utf-8", errors="replace")
        except (AttributeError, ValueError):
            pass


class Flink:
    def __init__(self, s: dict[str, str]):
        self.base = (
            f"{s['FLINK_REST_ENDPOINT'].rstrip('/')}/sql/v1/organizations/{s['ORGANIZATION_ID']}"
            f"/environments/{s['ENVIRONMENT_ID']}/statements"
        )
        self.pool, self.catalog, self.database = s["COMPUTE_POOL_ID"], s["CATALOG"], s["DATABASE"]
        self.auth = (s["FLINK_API_KEY"], s["FLINK_API_SECRET"])
        self.host = urlparse(self.base).netloc

    def _json(self, r: requests.Response) -> dict:
        if r.status_code in (401, 403):
            sys.exit(f"Flink API refused the key (HTTP {r.status_code}). Check CC_FLINK_API_KEY and its role.")
        r.raise_for_status()
        return r.json()

    def _next(self, page: dict) -> str | None:
        """Follow a pagination link only on the same host, so the key is never sent elsewhere."""
        nxt = (page.get("metadata") or {}).get("next")
        if nxt and urlparse(nxt).netloc not in ("", self.host):
            raise RuntimeError(f"refusing pagination link to another host: {urlparse(nxt).netloc}")
        return nxt

    def submit(self, sql: str, name: str) -> requests.Response:
        body = {
            "name": name,
            "spec": {
                "statement": sql,
                "compute_pool_id": self.pool,
                "properties": {"sql.current-catalog": self.catalog, "sql.current-database": self.database},
            },
        }
        return requests.post(self.base, json=body, auth=self.auth, timeout=30)

    def get(self, name: str) -> dict | None:
        r = requests.get(f"{self.base}/{name}", auth=self.auth, timeout=30)
        if r.status_code == 404:
            return None
        return self._json(r)

    def wait(self, name: str, timeout: int = 240) -> dict:
        deadline, st = time.time() + timeout, {}
        while time.time() < deadline:
            st = self.get(name) or {}
            if st.get("status", {}).get("phase") in TERMINAL | {"RUNNING"}:
                return st
            time.sleep(2)
        return st

    def rows(self, name: str, max_rows: int = 10, timeout: int = 60):
        url, seen, deadline = f"{self.base}/{name}/results", 0, time.time() + timeout
        while seen < max_rows and time.time() < deadline:
            page = self._json(requests.get(url, auth=self.auth, timeout=30))
            for item in (page.get("results") or {}).get("data") or []:
                yield item.get("row")
                seen += 1
                if seen >= max_rows:
                    return
            url = self._next(page)
            if not url:
                return
            time.sleep(1)

    def list_names(self) -> list[str]:
        names, url, params = [], self.base, {"page_size": 100}
        while url:
            page = self._json(requests.get(url, auth=self.auth, params=params, timeout=30))
            names += [s["name"] for s in page.get("data", [])]
            url, params = self._next(page), None
        return names

    def delete(self, name: str) -> bool:
        try:
            r = requests.delete(f"{self.base}/{name}", auth=self.auth, timeout=30)
            return r.status_code in (200, 202, 204, 404)
        except requests.RequestException:
            return False


def statement_name(path: Path) -> str:
    """A fixed name per file, so a second run finds the first run's statement instead of adding a copy."""
    return PREFIX + path.stem.lower().replace("_", "-")


def read_sql(path: Path) -> str:
    lines = path.read_text(encoding="utf-8").splitlines()
    while lines and (not lines[0].strip() or lines[0].lstrip().startswith("--")):
        lines.pop(0)  # header comments only: the agent prompt itself has a "---" line inside the string
    return "\n".join(lines).strip().rstrip(";")


SAFE_VALUE = re.compile(r"^[A-Za-z0-9._:-]{1,128}$")


def fill(sql: str, settings: dict[str, str]) -> str:
    """Replace ${CC_NAME} placeholders. Values must be plain identifiers, so a setting cannot change the SQL."""

    def value(m: re.Match) -> str:
        key = m.group(1)
        if key not in creds.OPTIONAL:
            sys.exit(f"SQL placeholder ${{CC_{key}}} is not allowed; only {sorted(creds.OPTIONAL)} can be filled in")
        v = settings.get(key, "")
        if not SAFE_VALUE.match(v):
            sys.exit(f"CC_{key} must be letters, digits, '.', '_', ':' or '-' only")
        return v

    return re.sub(r"\$\{CC_(\w+)\}", value, sql)


def run_once(flink, sql: str, name: str) -> tuple[str, str]:
    """Submit sql as statement `name` and wait. Returns (phase, detail)."""
    r = flink.submit(sql, name)
    if r.status_code >= 400:
        return "REJECTED", f"HTTP {r.status_code}: {r.text[:600]}"
    st = flink.wait(name)
    return st.get("status", {}).get("phase", "UNKNOWN"), st.get("status", {}).get("detail", "") or ""


def run_file(flink, path: Path, settings: dict[str, str] | None = None) -> bool:
    name, sql = statement_name(path), fill(read_sql(path), settings or creds.OPTIONAL)
    print(f"-> {path.name}  (statement {name})", flush=True)
    existing = flink.get(name)
    if existing:
        phase = existing.get("status", {}).get("phase")
        if phase in ("RUNNING", "COMPLETED"):
            print(f"   = already {phase.lower()}, skipped")
            return True
        print(f"   ! an earlier run ended {phase}; deleting it and running again")
        flink.delete(name)
        for _ in range(30):
            if not flink.get(name):
                break
            time.sleep(1)

    phase, detail = run_once(flink, sql, name)
    if phase == "FAILED" and "already exists" in detail.lower():
        print("   = the object already exists, skipped")
        return True
    if phase in ("FAILED", "REJECTED", "UNKNOWN"):
        print(f"   x {phase}: {detail}")
        if "already exists" in detail.lower() or "model" in detail.lower():
            print("     Hint: run `uv run cc-teardown`, then `uv run cc-setup` again.")
        return False
    print(f"   ok {phase}" + ("  (keeps running; do not stop it)" if phase == "RUNNING" else ""))
    table = created_table(sql)
    if table and hasattr(flink, "list_names") and not wait_for_table(flink, table):
        print(f"   x table `{table}` did not appear within 3 minutes; run cc-setup again")
        return False
    return True


def created_table(sql: str) -> str | None:
    m = re.match(r"\s*CREATE\s+TABLE\s+(?:IF\s+NOT\s+EXISTS\s+)?`?(\w+)`?", sql, re.I)
    return m.group(1) if m else None


def wait_for_table(flink: Flink, table: str, timeout: int = 180) -> bool:
    """A new table can report RUNNING before the catalog shows it; the next file needs it to exist."""
    deadline = time.time() + timeout
    while time.time() < deadline:
        phase, _ = run_once(flink, f"DESCRIBE `{table}`", f"{PREFIX}wait-{int(time.time() * 1000) % 10**9}")
        for name in [n for n in flink.list_names() if n.startswith(f"{PREFIX}wait-")]:
            flink.delete(name)
        if phase == "COMPLETED":
            return True
        time.sleep(5)
    return False


def check(s: dict[str, str]) -> bool:
    """Test each connection with the real credentials. Prints one line per check."""
    ok = True
    print(f"Settings from: {s['_source']}")
    flink = Flink(s)
    try:
        r = requests.get(flink.base, auth=flink.auth, params={"page_size": 1}, timeout=30)
        good = r.status_code == 200
        print(f"  {'ok' if good else 'x '} Flink REST API ({r.status_code})")
        ok &= good
    except requests.RequestException as e:
        print(f"  x  Flink REST API: {e}")
        ok = False
    try:
        r = requests.get(s["SCHEMA_REGISTRY_URL"].rstrip("/") + "/subjects",
                         auth=(s["SR_API_KEY"], s["SR_API_SECRET"]), timeout=30)
        good = r.status_code == 200
        print(f"  {'ok' if good else 'x '} Schema Registry ({r.status_code})")
        ok &= good
    except requests.RequestException as e:
        print(f"  x  Schema Registry: {e}")
        ok = False
    try:
        from confluent_kafka.admin import AdminClient

        md = AdminClient(creds.kafka_conf(s)).list_topics(timeout=20)
        print(f"  ok Kafka cluster ({len(md.topics)} topics visible)")
    except Exception as e:  # noqa: BLE001
        print(f"  x  Kafka cluster: {e}")
        ok = False
    if ok:
        phase, detail = run_once(flink, "SHOW MODELS", f"{PREFIX}check-{int(time.time()) % 10**6}")
        print(f"  {'ok' if phase in ('COMPLETED', 'RUNNING') else 'x '} Flink SQL runs on compute pool "
              f"{s['COMPUTE_POOL_ID']} ({phase}{': ' + detail if phase == 'FAILED' else ''})")
        ok &= phase in ("COMPLETED", "RUNNING")
        for name in flink.list_names():
            if name.startswith(f"{PREFIX}check-"):
                flink.delete(name)
    print("All checks passed. Next: uv run cc-setup" if ok else "Fix the failed check, then run this again.")
    return ok


def query(flink: Flink, sql: str) -> None:
    name = f"{PREFIX}query-{int(time.time() * 1000) % 10**9}"
    r = flink.submit(sql.strip().rstrip(";"), name)
    if r.status_code >= 400:
        sys.exit(f"HTTP {r.status_code}: {r.text[:600]}")
    try:
        st = flink.wait(name)
        if st.get("status", {}).get("phase") == "FAILED":
            sys.exit(st["status"].get("detail"))
        cols = [c["name"] for c in st.get("status", {}).get("traits", {}).get("schema", {}).get("columns", [])]
        print(" | ".join(cols))
        for row in flink.rows(name):
            print(" | ".join(str(v) for v in row))
    finally:
        flink.delete(name)


def main() -> None:
    utf8_console()
    parser = argparse.ArgumentParser(description="Deploy the Cold-Chain Guardian SQL to Confluent Cloud Flink")
    parser.add_argument("--creds", help="Settings file (default: .env in the repo root)")
    parser.add_argument("--check", action="store_true", help="Test the settings and connections, change nothing")
    parser.add_argument("--only", nargs="+", metavar="NN", help="Only these file numbers, e.g. --only 03 04")
    parser.add_argument("--query", help="Run one SQL statement with your key (any SQL, so take care), print up to 10 rows, then delete it")
    args = parser.parse_args()
    s = creds.load(args.creds)
    flink = Flink(s)

    if args.check:
        sys.exit(0 if check(s) else 1)
    if args.query:
        return query(flink, args.query)

    files = sorted(SQL_DIR.glob("*.sql"))
    if args.only:
        files = [f for f in files if f.name[:2] in args.only]
    print(f"Deploying to environment {s['ENVIRONMENT_ID']}, catalog '{s['CATALOG']}', database '{s['DATABASE']}'")
    for f in files:
        if not run_file(flink, f, s):
            sys.exit(1)
    print("Done. Next: `uv run cc-trucks` in one terminal and `uv run cc-dashboard` in another.")


def teardown_main() -> None:
    utf8_console()
    parser = argparse.ArgumentParser(description="Remove everything cc-setup created (keeps the shared model)")
    parser.add_argument("--creds", help="Settings file (default: .env in the repo root)")
    parser.add_argument("--yes", action="store_true", help="Do not ask for confirmation")
    args = parser.parse_args()
    s = creds.load(args.creds)
    flink = Flink(s)
    if not args.yes:
        answer = input(f"Delete the Cold-Chain Guardian tables, agent and statements in {s['ENVIRONMENT_ID']}? (y/n) ")
        if answer.strip().lower() != "y":
            print("Nothing changed.")
            return

    names = [n for n in flink.list_names() if n.startswith(PREFIX)]
    for n in names:
        print(f"-> delete statement {n}: {'ok' if flink.delete(n) else 'failed'}")
    time.sleep(5)
    drops = [f"DROP TABLE IF EXISTS `{t}`" for t in TABLES_TO_DROP[:2]]
    drops += [f"DROP AGENT IF EXISTS `{AGENT}`", f"DROP TABLE IF EXISTS `{TABLES_TO_DROP[2]}`"]
    failed = False
    for i, sql in enumerate(drops):
        name = f"{PREFIX}drop-{i}-{int(time.time()) % 10**6}"
        phase, detail = run_once(flink, sql, name)
        good = phase == "COMPLETED"
        failed |= not good
        print(f"-> {sql}: {'ok' if good else phase + ' ' + detail}")
        flink.delete(name)
    print("The model `coldchain_model` is kept. Remove it with DROP MODEL `coldchain_model` if you want." if not failed else
          "Some steps failed; see above. You can run cc-teardown again.")
    sys.exit(1 if failed else 0)


if __name__ == "__main__":
    main()
