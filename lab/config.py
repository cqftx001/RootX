"""Addresses of the isolated lab. They differ from StreamHub's development ports on purpose."""

from pathlib import Path

ROOT = Path(__file__).resolve().parents[1]
STREAMHUB = ROOT / ".streamhub"  # checkout of the pinned commit
STATE = ROOT / ".lab"  # process ids and logs
LOGS = STATE / "logs"  # one JSON file per service, read by lab/shipper.py
COMPOSE_FILE = ROOT / "lab" / "infra" / "compose.yml"
PROJECT = "rootx-lab"
# Shared by all checkouts, like the project itself. Not under TMPDIR, which can differ per shell.
LOCK_FILE = Path("/tmp") / f"{PROJECT}.lock"

MYSQL_PORT = 13306
REDIS_PORTS = tuple(range(17001, 17007))
REDIS_PASSWORD = "streamhub"  # of the application account; anonymous clients get nothing
KAFKA_BOOTSTRAP = "127.0.0.1:19092"
SERVICE_PORTS = {"api": 18080, "worker": 18081, "transcoder": 18082}  # in start order

AGENT_DB_PORT = 15432
AGENT_DB = f"postgresql://rootcause:rootcause@127.0.0.1:{AGENT_DB_PORT}/rootcause"

# Of python -m rootcause serve, together with ROOTCAUSE_PRINCIPALS.
SERVICE_ENV = {"ROOTCAUSE_DATABASE_URL": AGENT_DB}

# What the agent gets. These accounts are created by lab/infra and cannot write.
AGENT_ENV = {
    "ROOTCAUSE_MYSQL_HOST": "127.0.0.1",
    "ROOTCAUSE_MYSQL_PORT": str(MYSQL_PORT),
    "ROOTCAUSE_MYSQL_USER": "rootcause_ro",
    "ROOTCAUSE_MYSQL_PASSWORD": "rootcause_ro",
    "ROOTCAUSE_REDIS_HOST": "127.0.0.1",
    "ROOTCAUSE_REDIS_PORT": str(REDIS_PORTS[0]),
    "ROOTCAUSE_REDIS_USER": "rootcause_ro",
    "ROOTCAUSE_REDIS_PASSWORD": "rootcause_ro",
    "ROOTCAUSE_KAFKA_BOOTSTRAP": KAFKA_BOOTSTRAP,
    "ROOTCAUSE_PROMETHEUS_URL": "http://127.0.0.1:19090",
    "ROOTCAUSE_LOKI_URL": "http://127.0.0.1:13100",
    "ROOTCAUSE_STATEMENT_HISTORY": str(STATE / "statement-history.jsonl"),
}
