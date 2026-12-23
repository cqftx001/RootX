"""Stores and loads recorded incidents: three files, written once, checked against their hashes."""

import hashlib
import json
from collections.abc import Sequence
from dataclasses import dataclass
from datetime import datetime
from pathlib import Path

from pydantic import ValidationError

from rootcause.contracts.incident import Incident, Scope
from rootcause.contracts.snapshot import SamplingCost, SnapshotIncident, SnapshotManifest, SnapshotReading

MANIFEST, INCIDENT, READINGS = "manifest.json", "incident.json", "readings.jsonl"


class SnapshotError(Exception):
    """The files are not what was recorded."""


@dataclass(frozen=True)
class Snapshot:
    manifest: SnapshotManifest
    incident: Incident
    scope: Scope
    readings: tuple[SnapshotReading, ...]


def _identity(readings: str, incident: Incident, scope: Scope, as_of: datetime, commit: str) -> str:
    """Covers everything an answer or a diagnosis depends on."""
    parts = (
        readings,
        as_of.isoformat(),
        commit,
        incident.model_dump(mode="json", exclude={"snapshot_id"}),
        {name: sorted(v) if isinstance(v, list) else v for name, v in scope.model_dump(mode="json").items()},
    )
    canonical = json.dumps(parts, sort_keys=True, separators=(",", ":"), ensure_ascii=False)
    return f"snap_{hashlib.sha256(canonical.encode()).hexdigest()[:24]}"


def save(
    folder: Path,
    *,
    incident: Incident,
    scope: Scope,
    readings: Sequence[SnapshotReading],
    as_of: datetime,
    streamhub_commit: str,
    sampling: dict[str, SamplingCost],
) -> Snapshot:
    """Refuses to replace a recording, and to store anything from after the cutoff."""
    if any(max(r.observed_at, r.available_at) > as_of for r in readings):
        raise SnapshotError("a reading is later than the cutoff")
    lines = "".join(reading.model_dump_json(exclude_defaults=True) + "\n" for reading in readings).encode()
    digest = hashlib.sha256(lines).hexdigest()
    snapshot_id = _identity(digest, incident, scope, as_of, streamhub_commit)
    named = incident.model_copy(update={"snapshot_id": snapshot_id})
    text = SnapshotIncident(incident=named, scope=scope).model_dump_json(indent=2).encode()
    manifest = SnapshotManifest(
        snapshot_id=snapshot_id,
        as_of=as_of,
        streamhub_commit=streamhub_commit,
        readings_sha256=digest,
        sampling=sampling,
    )
    folder.mkdir(parents=True)  # an existing one is an error
    # The manifest comes last: without it, a half-written recording does not load.
    for name, content in (
        (READINGS, lines),
        (INCIDENT, text),
        (MANIFEST, manifest.model_dump_json(indent=2).encode()),
    ):
        (folder / name).write_bytes(content)
        (folder / name).chmod(0o444)
    return load(folder)


def load(folder: Path) -> Snapshot:
    try:
        manifest = SnapshotManifest.model_validate_json((folder / MANIFEST).read_bytes())
        described = SnapshotIncident.model_validate_json((folder / INCIDENT).read_bytes())
        lines = (folder / READINGS).read_bytes()
        digest = hashlib.sha256(lines).hexdigest()
        identity = _identity(
            digest, described.incident, described.scope, manifest.as_of, manifest.streamhub_commit
        )
        if digest != manifest.readings_sha256:
            raise SnapshotError(f"{READINGS} was changed")
        if not identity == manifest.snapshot_id == described.incident.snapshot_id:
            raise SnapshotError(f"{INCIDENT} or {MANIFEST} was changed")
        readings = tuple(SnapshotReading.model_validate_json(line) for line in lines.splitlines())
    except OSError as error:
        raise SnapshotError(f"incomplete recording: {error.filename}") from error
    except ValidationError as error:
        raise SnapshotError(f"not a recording: {error.title}") from error
    return Snapshot(manifest, described.incident, described.scope, readings)
