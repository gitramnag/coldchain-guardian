"""Load the Confluent Cloud settings the app needs.

Sources, first match wins for each key:
  1. Environment variables (CC_KAFKA_BOOTSTRAP, ...).
  2. A .env file: --creds <path>, else $CC_ENV_FILE, else ./.env in the repo root.
  3. Optional shortcut: the credential card that Confluent's quickstart-streamhouse
     `uv run deploy` writes (F1_* keys). It is used only when it exists next to this repo,
     or when you pass it with --creds.

Copy .env.example to .env and fill in your own environment's values. See README.md.
"""

from __future__ import annotations

import os
import sys
from pathlib import Path

from dotenv import dotenv_values

ROOT = Path(__file__).resolve().parent.parent
QUICKSTART_CARD = ROOT.parent / "quickstart-streamhouse" / "tmp" / "agentic-pit-decisions-card.env"

# App key -> (what it is, where to find it in Confluent Cloud). The F1_ name is the quickstart card's key.
KEYS: dict[str, tuple[str, str]] = {
    "KAFKA_BOOTSTRAP": ("Kafka bootstrap server", "Cluster > Cluster settings > Bootstrap server"),
    "KAFKA_API_KEY": ("Kafka API key", "Cluster > API keys"),
    "KAFKA_API_SECRET": ("Kafka API secret", "Cluster > API keys"),
    "SCHEMA_REGISTRY_URL": ("Schema Registry endpoint", "Environment > Schema Registry > Endpoint"),
    "SR_API_KEY": ("Schema Registry API key", "Environment > Schema Registry > API keys"),
    "SR_API_SECRET": ("Schema Registry API secret", "Environment > Schema Registry > API keys"),
    "FLINK_REST_ENDPOINT": ("Flink REST endpoint, e.g. https://flink.us-east-1.aws.confluent.cloud",
                            "Environment > Flink > Endpoints"),
    "ORGANIZATION_ID": ("Organization ID", "Administration > Organization settings"),
    "ENVIRONMENT_ID": ("Environment ID (env-...)", "Environment overview"),
    "COMPUTE_POOL_ID": ("Flink compute pool ID (lfcp-...)", "Environment > Flink > Compute pools"),
    "CATALOG": ("Flink catalog = the environment display name", "Environment overview"),
    "DATABASE": ("Flink database = the Kafka cluster display name", "Cluster overview"),
    "FLINK_API_KEY": ("Flink API key", "Environment > Flink > API keys"),
    "FLINK_API_SECRET": ("Flink API secret", "Environment > Flink > API keys"),
}
# Which Confluent-hosted text model the agent uses. Run SHOW MODELS in a Flink SQL workspace to list them.
OPTIONAL: dict[str, str] = {"MODEL": "anthropic.claude-sonnet-4-6"}


def _read(path: Path) -> dict[str, str]:
    raw = {k: (v or "").strip() for k, v in dotenv_values(path).items()}
    out = {}
    for key in list(KEYS) + list(OPTIONAL):
        out[key] = raw.get(f"CC_{key}") or raw.get(f"F1_{key}") or ""
    return out


def load(explicit: str | None = None) -> dict[str, str]:
    """Return the settings as plain keys (KAFKA_BOOTSTRAP, ...). Exits with a clear message when any is missing."""
    file_path: Path | None = None
    if explicit:
        file_path = Path(explicit)
        if not file_path.exists():
            sys.exit(f"Settings file not found: {file_path}")
    elif os.environ.get("CC_ENV_FILE"):
        file_path = Path(os.environ["CC_ENV_FILE"])
    elif (ROOT / ".env").exists():
        file_path = ROOT / ".env"
    elif QUICKSTART_CARD.exists():
        file_path = QUICKSTART_CARD

    settings = _read(file_path) if file_path and file_path.exists() else {k: "" for k in list(KEYS) + list(OPTIONAL)}
    for key in settings:
        if os.environ.get(f"CC_{key}"):
            settings[key] = os.environ[f"CC_{key}"].strip()
    for key, default in OPTIONAL.items():
        settings[key] = settings.get(key) or default

    missing = [k for k in KEYS if not settings.get(k)]
    if missing:
        where = f" (read from {file_path})" if file_path else ""
        lines = "\n".join(f"  CC_{k:<22} {KEYS[k][0]}  [{KEYS[k][1]}]" for k in missing)
        sys.exit(
            f"Missing Confluent Cloud settings{where}:\n{lines}\n\n"
            "Copy .env.example to .env and fill these in, or set them as environment variables.\n"
            "See README.md > Deploy in your own Confluent Cloud environment."
        )
    for key in ("FLINK_REST_ENDPOINT", "SCHEMA_REGISTRY_URL"):
        if not settings[key].lower().startswith("https://"):
            sys.exit(f"CC_{key} must start with https:// so the API key is never sent in clear text")
    settings["_source"] = str(file_path) if file_path else "environment variables"
    return settings


def bootstrap(card: dict[str, str]) -> str:
    b = card["KAFKA_BOOTSTRAP"]
    return b.split("://", 1)[-1] if "://" in b else b


def kafka_conf(card: dict[str, str]) -> dict[str, str]:
    return {
        "bootstrap.servers": bootstrap(card),
        "security.protocol": "SASL_SSL",
        "sasl.mechanisms": "PLAIN",
        "sasl.username": card["KAFKA_API_KEY"],
        "sasl.password": card["KAFKA_API_SECRET"],
    }


def sr_conf(card: dict[str, str]) -> dict[str, str]:
    return {
        "url": card["SCHEMA_REGISTRY_URL"],
        "basic.auth.user.info": f"{card['SR_API_KEY']}:{card['SR_API_SECRET']}",
    }
