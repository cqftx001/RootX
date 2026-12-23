"""Checks rootcause/resources against a StreamHub checkout. Needs a JDK to run StreamHub's own RedisKeys.

Usage: python scripts/verify_streamhub.py <path to StreamHub>
"""

import json
import re
import subprocess
import sys
import tempfile
from pathlib import Path

from rootcause.resources import INVENTORY, Inventory
from rootcause.tools.models import EVENT_KEYS

HERE = Path(__file__).resolve().parent
VECTORS = HERE.parent / "tests" / "fixtures" / "redis_keys.json"

_CREATE = re.compile(r"CREATE TABLE (\w+)\s*\((.*?)\n\)", re.S)
_INDEX = re.compile(r"(?:ADD\s+)?(?:UNIQUE\s+)?(?:INDEX|KEY)\s+(\w+)\s*\(([^)]*)\)")
_PRIMARY = re.compile(r"PRIMARY KEY\s*\(([^)]*)\)")
_INLINE_PRIMARY = re.compile(r"^\s*(\w+)\s[^\n]*PRIMARY KEY\s*,?\s*$", re.M)
_ALTER = re.compile(r"ALTER TABLE (\w+)(.*?);", re.S)
_DROP_INDEX = re.compile(r"DROP (?:INDEX|KEY)\s+(\w+)")
_LISTENER = re.compile(r"@KafkaListener\((.*?)\)\s*public", re.S)
_CONSTANT = re.compile(r'String (\w+) = "([^"]+)"')


def _columns(text: str) -> tuple[str, ...]:
    return tuple(column.strip() for column in text.split(","))


def _migration_version(path: Path) -> int:
    return int(re.match(r"V(\d+)__", path.name).group(1))


def read_indexes(root: Path) -> dict[str, dict[str, tuple[str, ...]]]:
    """Replays the Flyway scripts in version order and returns table -> index -> columns."""
    tables: dict[str, dict[str, tuple[str, ...]]] = {}
    scripts = sorted(root.glob("*/src/main/resources/db/migration/*/V*.sql"), key=_migration_version)
    for script in scripts:
        sql = re.sub(r"--[^\n]*", "", script.read_text(encoding="utf-8"))
        for table, body in _CREATE.findall(sql):
            indexes = {name: _columns(columns) for name, columns in _INDEX.findall(body)}
            if match := _PRIMARY.search(body) or _INLINE_PRIMARY.search(body):
                indexes["PRIMARY"] = _columns(match.group(1))
            tables[table] = indexes
        for table, body in _ALTER.findall(sql):
            for name in _DROP_INDEX.findall(body):
                tables[table].pop(name, None)
            tables[table].update({name: _columns(columns) for name, columns in _INDEX.findall(body)})
        for table in re.findall(r"DROP TABLE (?:IF EXISTS )?(\w+)", sql):
            tables.pop(table, None)
    return tables


def read_topics(root: Path) -> dict[str, str]:
    """Java constant name -> topic."""
    source = next(root.glob("streamhub-common/src/main/java/**/KafkaTopics.java"))
    return {k: v for k, v in _CONSTANT.findall(source.read_text(encoding="utf-8")) if k != "DLQ_SUFFIX"}


def read_consumer_groups(root: Path) -> dict[str, str]:
    """Consumer group -> topic, for listeners that name their group."""
    topics = read_topics(root)
    groups: dict[str, str] = {}
    for source in root.glob("*/src/main/java/**/*.java"):
        for arguments in _LISTENER.findall(source.read_text(encoding="utf-8")):
            group = re.search(r'groupId = "([^"]+)"', arguments)
            topic = re.search(r"topics = KafkaTopics\.(\w+)(\s*\+)?", arguments)
            if group and topic and not topic.group(2):  # a "+" means a dead-letter listener
                groups[group.group(1)] = topics[topic.group(1)]
    return groups


def find_drift(root: Path, inventory: Inventory = INVENTORY) -> list[str]:
    problems: list[str] = []

    topics = set(read_topics(root).values())
    problems += [f"topic {name} is not in KafkaTopics" for name in sorted(inventory.topics - topics)]

    groups = read_consumer_groups(root)
    for group, topic in inventory.consumer_groups.items():
        if groups.get(group) != topic:
            problems.append(f"group {group}: inventory says {topic}, source says {groups.get(group)}")

    tables = read_indexes(root)
    for table, indexes in inventory.tables.items():
        if tables.get(table) != indexes:
            problems.append(f"table {table}: inventory says {indexes}, source says {tables.get(table)}")

    names = {
        match.group(1)
        for path in root.glob("*/src/main/resources/application.yml")
        if (match := re.search(r"application:\s*\n\s*name:\s*(\S+)", path.read_text(encoding="utf-8")))
    }
    problems += [f"service {name} has no application.yml" for name in sorted(inventory.services - names)]
    return problems


# Where a consumer group's topic takes the key of its messages from, by the id that the tools look for.
KEYED_BY = {"video_id": ("VideoPublished", "videoId"), "viewer_id": ("FollowEvent", "followerId")}


def wrong_keys(root: Path) -> list[str]:
    """The key decides on the partition, so another one would mislead the search for an event."""
    problems = []
    for group, name in EVENT_KEYS.items():
        event, field = KEYED_BY[name]
        source = next(root.glob(f"streamhub-common/src/main/java/**/{event}.java")).read_text(
            encoding="utf-8"
        )
        found = re.search(r"String partitionKey\(\) \{\s*return Long\.toString\((\w+)(?:\(\))?\);", source)
        if found is None or found.group(1) != field:
            problems.append(f"group {group}: {event} is no longer keyed by {field}")
    return problems


def read_java_vectors(root: Path) -> dict[str, object]:
    """Compiles StreamHub's RedisKeys and prints the keys and shards it really produces."""
    source = next(root.glob("streamhub-common/src/main/java/**/RedisKeys.java"))
    with tempfile.TemporaryDirectory() as out:
        subprocess.run(["javac", "-d", out, source, HERE / "RedisKeyVectors.java"], check=True)
        run = subprocess.run(
            ["java", "-cp", out, "RedisKeyVectors"], capture_output=True, text=True, check=True
        )
    return json.loads(run.stdout)


def main() -> int:
    if len(sys.argv) != 2:
        print(__doc__, file=sys.stderr)
        return 2
    root = Path(sys.argv[1])
    head = subprocess.run(
        ["git", "-C", str(root), "rev-parse", "HEAD"], capture_output=True, text=True, check=True
    ).stdout.strip()
    problems = find_drift(root) + wrong_keys(root)
    if read_java_vectors(root) != json.loads(VECTORS.read_text(encoding="utf-8")):
        problems.append(f"RedisKeys no longer produces {VECTORS.name}")
    if head != INVENTORY.commit:
        problems.insert(0, f"checkout is at {head}, inventory is pinned to {INVENTORY.commit}")
    for problem in problems:
        print(f"DRIFT {problem}")
    if not problems:
        print(f"resources match StreamHub {head[:7]}")
    return 1 if problems else 0


if __name__ == "__main__":
    sys.exit(main())
