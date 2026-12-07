"""
Session snapshotting, validated recovery and failure degradation for Arcade.

This module gives a game a crash-safe session progress system on top of the
existing manual save:

* Periodic snapshots are driven from the game loop with
  :meth:`SessionSnapshotManager.update` (or from an optional background
  thread with :meth:`SessionSnapshotManager.start_background`).
* Important game events (checkpoints, level transitions, key presses, ...)
  trigger an immediate snapshot through
  :meth:`SessionSnapshotManager.notify_event`.
* Every snapshot is written through a streaming container format with a
  magic prefix, format version, payload length and a CRC-32 consistency
  marker. Snapshots are published atomically (temp file + ``os.replace``).
* Recovery validates every candidate (magic, version, length, checksum and
  optional semantic validator) and always picks the newest *valid* snapshot.
* If no session snapshot can be recovered, the manager degrades gracefully to
  the last manual save and then to a configured default state; total failure
  is reported as a structured :class:`RecoveryResult` instead of crashing.

The required traceability structure is the snapshot table
(:class:`SnapshotTable`) whose rows expose exactly the four columns
``snapshot``, ``trigger_event``, ``consistency_marker`` and
``recovery_result``. It is persisted as ``snapshot_ledger.jsonl`` (append
only, tolerant of a torn final line) and as ``snapshot_table.csv`` (the
four-column table).

Performance
-----------
Large buffer-like states (``bytes``/``bytearray``) are streamed straight to
disk while the CRC is accumulated in the same pass; ordinary Python state is
pickled with protocol 5 directly into the checksummed file sink, so a
100 MiB state is snapshotted well inside the 200 ms budget on typical
hardware (see ``benchmarks/session_snapshot/bench.py``).

Crash model
-----------
A process crash can leave ``*.snap.tmp`` files or a published snapshot whose
ledger row was not appended yet. Startup preparation removes temp files and
reconciles the table by scanning the snapshot directory, so repeated crashes
are handled idempotently.
"""

from __future__ import annotations

import contextlib
import csv
import json
import logging
import os
import pickle
import re
import threading
import time
import zlib
from collections.abc import Callable
from dataclasses import dataclass, field, fields
from enum import StrEnum
from pathlib import Path
from typing import Any

__all__ = [
    "ARCADE_SESSION_DIR_ENV",
    "CAPTURE_STATUS_FAILED",
    "CAPTURE_STATUS_OK",
    "CAPTURE_STATUS_TORN",
    "LEDGER_NAME",
    "MANUAL_SAVE_NAME",
    "TABLE_CSV_NAME",
    "TRIGGER_MANUAL",
    "TRIGGER_PERIODIC",
    "TRIGGER_STARTUP",
    "ArcadeSnapshotHook",
    "CaptureResult",
    "CaptureStatus",
    "ConsistencyMarker",
    "RecoveryResult",
    "RecoveryStatus",
    "SessionSnapshotManager",
    "SnapshotCaptureError",
    "SnapshotConsistencyError",
    "SnapshotCorruptError",
    "SnapshotError",
    "SnapshotFormatError",
    "SnapshotManager",
    "SnapshotRecord",
    "SnapshotRecoveryError",
    "SnapshotStore",
    "SnapshotTable",
    "attach_arcade_window",
    "capture_snapshot",
    "create_snapshot_manager",
    "read_snapshot_table",
    "default_arcade_key_events",
    "recover_session",
]

LOG = logging.getLogger("arcade.session_snapshot")

#: Environment variable used as the default snapshot directory.
ARCADE_SESSION_DIR_ENV = "ARCADE_SESSION_DIR"

FORMAT_NAME = "arcade.session_snapshot"
FORMAT_VERSION = 1

#: Fixed prefix every snapshot container starts with.
MAGIC_PREFIX = b"ARCADE-SNAPSHOT/1\n"

#: Fixed-size header block. The JSON header is padded with spaces so the final
#: header (with checksum/length known after streaming) can overwrite the
#: placeholder in place without moving the payload.
HEADER_BLOCK = 1024

SNAPSHOT_PREFIX = "snap_"
SNAPSHOT_SUFFIX = ".snap"
TMP_SUFFIX = ".tmp"

#: File name used for the in-library manual save fallback.
MANUAL_SAVE_NAME = "manual_save.snap"

LEDGER_NAME = "snapshot_ledger.jsonl"
TABLE_CSV_NAME = "snapshot_table.csv"

TRIGGER_PERIODIC = "periodic"
TRIGGER_MANUAL = "manual"
TRIGGER_STARTUP = "startup"

CAPTURE_STATUS_OK = "ok"
CAPTURE_STATUS_TORN = "aborted_torn"
CAPTURE_STATUS_FAILED = "failed"

#: Recovery result vocabulary written into the table's last column.
RECOVERY_RECOVERED = "recovered"
RECOVERY_RECOVERED_OLDER = "recovered_older_snapshot"
RECOVERY_CORRUPT_SKIPPED = "corrupt_skipped"
RECOVERY_INVALID_SKIPPED = "invalid_skipped"
RECOVERY_DECODE_FAILED = "decode_failed"
RECOVERY_SEMANTIC_INVALID = "semantic_invalid"
RECOVERY_FALLBACK_MANUAL = "fallback_manual_save"
RECOVERY_FALLBACK_DEFAULT = "fallback_default_state"
RECOVERY_FAILED = "failed"
RECOVERY_DISCARDED_TORN = "discarded_torn"

_MARKER_PREFIX = "arcade-snapshot-marker/1"
_FILENAME_RE = re.compile(r"^snap_(\d{12})_(\d+)\.snap$")
_CHUNK_SIZE = 1 << 20
_UNSET: Any = object()


class CaptureStatus(StrEnum):
    """Outcome of a single snapshot capture attempt."""

    OK = CAPTURE_STATUS_OK
    TORN = CAPTURE_STATUS_TORN
    FAILED = CAPTURE_STATUS_FAILED


class RecoveryStatus(StrEnum):
    """Outcome of a recovery attempt, including degradation levels."""

    RECOVERED_SNAPSHOT = "recovered_snapshot"
    RECOVERED_OLDER_SNAPSHOT = "recovered_older_snapshot"
    FALLBACK_MANUAL_SAVE = RECOVERY_FALLBACK_MANUAL
    FALLBACK_DEFAULT_STATE = RECOVERY_FALLBACK_DEFAULT
    FAILED = RECOVERY_FAILED


class MarkerStatus(StrEnum):
    """Consistency state carried by a :class:`ConsistencyMarker`."""

    CONSISTENT = "consistent"
    TORN = "torn"
    PENDING = "pending"
    UNKNOWN = "unknown"


class SnapshotError(RuntimeError):
    """Base class for all session snapshot errors."""


class SnapshotCaptureError(SnapshotError):
    """A snapshot could not be serialized or published."""


class SnapshotConsistencyError(SnapshotCaptureError):
    """A snapshot was rejected because the state changed while captured."""

    def __init__(self, message: str, record: SnapshotRecord | None = None) -> None:
        super().__init__(message)
        self.record = record


class SnapshotCorruptError(SnapshotError):
    """A snapshot container is unreadable or fails its consistency check."""


class SnapshotFormatError(SnapshotCorruptError):
    """A snapshot payload uses an unknown or incompatible codec."""


class SnapshotRecoveryError(SnapshotError):
    """No snapshot, manual save or default state could be recovered."""


@dataclass(frozen=True)
class ConsistencyMarker:
    """The consistency marker stored in the table.

    The encoded form is a compact ``key=value`` string such as
    ``arcade-snapshot-marker/1;status=consistent;algo=crc32;crc32=...``.
    """

    status: str = MarkerStatus.CONSISTENT.value
    checksum: str = ""
    algorithm: str = "crc32"
    payload_length: int = 0
    revision: int | None = None
    format_version: int = FORMAT_VERSION

    def encode(self) -> str:
        revision = "none" if self.revision is None else str(self.revision)
        return ";".join(
            (
                _MARKER_PREFIX,
                f"status={self.status}",
                f"algo={self.algorithm}",
                f"crc32={self.checksum}",
                f"len={self.payload_length}",
                f"rev={revision}",
                f"fmt={self.format_version}",
            )
        )

    @classmethod
    def parse(cls, text: str) -> ConsistencyMarker:
        values: dict[str, str] = {}
        for chunk in text.split(";"):
            if "=" in chunk:
                key, value = chunk.split("=", 1)
                values[key.strip()] = value.strip()
        revision_text = values.get("rev", "none")
        try:
            revision = None if revision_text in ("", "none", "None") else int(revision_text)
        except ValueError:
            revision = None
        try:
            length = int(values.get("len", "0") or "0")
        except ValueError:
            length = 0
        try:
            version = int(values.get("fmt", str(FORMAT_VERSION)))
        except ValueError:
            version = FORMAT_VERSION
        return cls(
            status=values.get("status", MarkerStatus.UNKNOWN.value),
            checksum=values.get("crc32", ""),
            algorithm=values.get("algo", "crc32"),
            payload_length=length,
            revision=revision,
            format_version=version,
        )


@dataclass
class SnapshotRecord:
    """One row of the snapshot table.

    The first four fields are the mandated table columns. ``snapshot`` is the
    snapshot file name (or a special label for manual/default fallbacks),
    ``trigger_event`` is the event that requested the capture,
    ``consistency_marker`` is the encoded :class:`ConsistencyMarker`, and
    ``recovery_result`` records what recovery did with this row.
    """

    snapshot: str
    trigger_event: str
    consistency_marker: str
    recovery_result: str = ""
    seq: int = 0
    created_at: float = 0.0
    size_bytes: int = 0
    detail: str = ""

    def column_row(self) -> dict[str, str]:
        """Return exactly the four mandated table columns."""
        return {
            "snapshot": self.snapshot,
            "trigger_event": self.trigger_event,
            "consistency_marker": self.consistency_marker,
            "recovery_result": self.recovery_result,
        }

    def to_dict(self) -> dict[str, Any]:
        return {item.name: getattr(self, item.name) for item in fields(self)}

    @classmethod
    def from_dict(cls, data: dict[str, Any]) -> SnapshotRecord:
        known = {item.name for item in fields(cls)}
        return cls(**{key: value for key, value in data.items() if key in known})


@dataclass
class CaptureResult:
    """Result of a non-raising snapshot capture attempt."""

    ok: bool
    status: str
    trigger_event: str
    record: SnapshotRecord | None = None
    path: Path | None = None
    elapsed_ms: float = 0.0
    error: str | None = None


@dataclass
class RecoveryResult:
    """Structured result of :meth:`SessionSnapshotManager.recover`.

    ``ok`` is true for every non-failed outcome, including degraded recovery
    from the manual save or a default state.
    """

    status: RecoveryStatus
    state: Any = None
    record: SnapshotRecord | None = None
    source: str = ""
    candidates_checked: int = 0
    skipped: list[dict[str, str]] = field(default_factory=list)
    detail: str = ""

    @property
    def ok(self) -> bool:
        return self.status is not RecoveryStatus.FAILED

    @property
    def used_session_snapshot(self) -> bool:
        return self.status in (
            RecoveryStatus.RECOVERED_SNAPSHOT,
            RecoveryStatus.RECOVERED_OLDER_SNAPSHOT,
        )


class SnapshotTable:
    """The ``snapshot - trigger event - consistency marker - recovery result`` table.

    Rows are kept in insertion order. The table is persisted as a JSON Lines
    ledger and a CSV file with exactly :attr:`COLUMNS` as its header.
    """

    COLUMNS: tuple[str, ...] = (
        "snapshot",
        "trigger_event",
        "consistency_marker",
        "recovery_result",
    )

    def __init__(self, directory: str | Path) -> None:
        self.directory = Path(directory)
        self.ledger_path = self.directory / LEDGER_NAME
        self.csv_path = self.directory / TABLE_CSV_NAME
        self._rows: list[SnapshotRecord] = []
        self._lock = threading.RLock()
        self._load()

    @property
    def rows(self) -> list[SnapshotRecord]:
        with self._lock:
            return list(self._rows)

    @property
    def records(self) -> list[SnapshotRecord]:
        return self.rows

    def __len__(self) -> int:
        with self._lock:
            return len(self._rows)

    def __iter__(self):
        return iter(self.rows)

    def get(self, snapshot: str) -> SnapshotRecord | None:
        with self._lock:
            for row in reversed(self._rows):
                if row.snapshot == snapshot:
                    return row
        return None

    def column_dicts(self) -> list[dict[str, str]]:
        """Return all rows as dictionaries keyed by the four column names."""
        with self._lock:
            return [row.column_row() for row in self._rows]

    def add(self, record: SnapshotRecord) -> SnapshotRecord:
        with self._lock:
            self._rows.append(record)
            self._append_ledger_locked(record)
            self._write_csv_locked()
            return record

    def reconcile_missing(self, records: list[SnapshotRecord]) -> int:
        """Append rows for snapshot files that exist but have no ledger row."""
        with self._lock:
            existing = {row.snapshot for row in self._rows}
            missing = [record for record in records if record.snapshot not in existing]
            if not missing:
                return 0
            self._rows.extend(missing)
            self._rewrite_ledger_locked()
            self._write_csv_locked()
            return len(missing)

    def update_recovery(
        self,
        snapshot: str,
        recovery_result: str,
        detail: str | None = None,
    ) -> SnapshotRecord | None:
        with self._lock:
            row = self.get(snapshot)
            if row is None:
                return None
            row.recovery_result = recovery_result
            if detail is not None:
                row.detail = detail[:500]
            self._rewrite_ledger_locked()
            self._write_csv_locked()
            return row

    def _load(self) -> None:
        if not self.ledger_path.exists():
            return
        try:
            lines = self.ledger_path.read_text(encoding="utf-8").splitlines()
        except OSError as exc:
            LOG.warning("Could not read snapshot ledger %s: %s", self.ledger_path, exc)
            return
        for line in lines:
            line = line.strip()
            if not line:
                continue
            try:
                data = json.loads(line)
                if isinstance(data, dict):
                    self._rows.append(SnapshotRecord.from_dict(data))
            except (json.JSONDecodeError, TypeError, ValueError):
                LOG.warning("Ignoring torn/unreadable ledger line in %s", self.ledger_path)
        self._write_csv_locked()

    def _append_ledger_locked(self, record: SnapshotRecord) -> None:
        try:
            with self.ledger_path.open("a", encoding="utf-8") as handle:
                handle.write(json.dumps(record.to_dict(), sort_keys=True, ensure_ascii=False))
                handle.write("\n")
                handle.flush()
        except OSError as exc:
            LOG.warning("Could not append snapshot ledger: %s", exc)

    def _rewrite_ledger_locked(self) -> None:
        temporary = self.ledger_path.with_name(self.ledger_path.name + TMP_SUFFIX)
        try:
            with temporary.open("w", encoding="utf-8") as handle:
                for row in self._rows:
                    handle.write(json.dumps(row.to_dict(), sort_keys=True, ensure_ascii=False))
                    handle.write("\n")
                handle.flush()
            os.replace(temporary, self.ledger_path)
        except OSError as exc:
            LOG.warning("Could not rewrite snapshot ledger: %s", exc)
            with contextlib.suppress(OSError):
                temporary.unlink()

    def _write_csv_locked(self) -> None:
        temporary = self.csv_path.with_name(self.csv_path.name + TMP_SUFFIX)
        try:
            with temporary.open("w", encoding="utf-8", newline="") as handle:
                writer = csv.writer(handle, lineterminator="\n")
                writer.writerow(self.COLUMNS)
                for row in self._rows:
                    writer.writerow(
                        [
                            row.snapshot,
                            row.trigger_event,
                            row.consistency_marker,
                            row.recovery_result,
                        ]
                    )
                handle.flush()
            os.replace(temporary, self.csv_path)
        except OSError as exc:
            LOG.warning("Could not write snapshot table CSV: %s", exc)
            with contextlib.suppress(OSError):
                temporary.unlink()


class _CrcSink:
    """File-like sink that accumulates CRC-32 and byte count while writing."""

    def __init__(self, handle: Any) -> None:
        self._handle = handle
        self.crc = 0
        self.length = 0

    def write(self, data: Any) -> int:
        self.crc = zlib.crc32(data, self.crc)
        written = self._handle.write(data)
        self.length += len(data)
        return written

    def flush(self) -> None:
        self._handle.flush()


@dataclass
class InspectedSnapshot:
    path: Path
    header: dict[str, Any]
    crc32: int


@dataclass
class CaptureArtifact:
    """A fully streamed temp capture awaiting consistency verdict and commit."""

    tmp_path: Path
    final_path: Path
    header: dict[str, Any]
    crc32: int
    payload_length: int
    codec_name: str
    seq: int

    def rewrite_header(self, marker_status: str) -> None:
        self.header["marker_status"] = marker_status
        block = encode_header_block(self.header)
        with self.tmp_path.open("r+b") as handle:
            handle.seek(0)
            written = handle.write(block)
            handle.flush()
        if written != HEADER_BLOCK:
            raise SnapshotError("Failed to rewrite the fixed-size snapshot header")

    def commit(self) -> Path:
        os.replace(self.tmp_path, self.final_path)
        return self.final_path

    def discard(self) -> None:
        with contextlib.suppress(OSError):
            self.tmp_path.unlink()


def encode_header_block(header: dict[str, Any]) -> bytes:
    """Serialize ``header`` into the fixed-size, magic-prefixed header block."""
    json_text = json.dumps(header, sort_keys=True, separators=(",", ":"), ensure_ascii=False)
    json_bytes = json_text.encode("utf-8")
    body = MAGIC_PREFIX + json_bytes + b"\n"
    if len(body) > HEADER_BLOCK:
        raise SnapshotError(f"Snapshot header is too large: {len(body)} > {HEADER_BLOCK} bytes")
    return body + b" " * (HEADER_BLOCK - len(body))


def parse_header_block(block: bytes) -> dict[str, Any]:
    """Parse and minimally validate a header block read from a snapshot file."""
    if len(block) < len(MAGIC_PREFIX) or not block.startswith(MAGIC_PREFIX):
        raise SnapshotCorruptError("snapshot magic prefix missing or invalid")
    rest = block[len(MAGIC_PREFIX) :]
    line = rest.split(b"\n", 1)[0]
    try:
        header = json.loads(line.decode("utf-8"))
    except (UnicodeDecodeError, json.JSONDecodeError) as exc:
        raise SnapshotCorruptError(f"snapshot header is not valid JSON: {exc}") from exc
    if not isinstance(header, dict) or header.get("format") != FORMAT_NAME:
        raise SnapshotCorruptError("snapshot format identifier mismatch")
    try:
        version = int(header.get("version", 0))
    except (TypeError, ValueError) as exc:
        raise SnapshotCorruptError("snapshot format version is invalid") from exc
    if version > FORMAT_VERSION:
        raise SnapshotCorruptError(f"snapshot uses unsupported newer format version {version}")
    for key in ("payload_length", "crc32", "codec"):
        if key not in header:
            raise SnapshotCorruptError(f"snapshot header missing {key!r}")
    return header


def stream_state_payload(state: Any, sink: _CrcSink) -> str:
    """Stream ``state`` into ``sink`` and return the codec name used.

    Buffer-like states use a raw fast path (no pickle overhead or extra
    full-payload copy); everything else is pickled with protocol 5 directly
    into the checksummed sink.
    """
    if isinstance(state, bytes):
        sink.write(state)
        return "raw-bytes"
    if isinstance(state, bytearray):
        sink.write(state)
        return "raw-bytearray"
    if isinstance(state, memoryview):
        sink.write(state)
        return "raw-memoryview"
    pickler = pickle.Pickler(sink, protocol=pickle.HIGHEST_PROTOCOL)
    pickler.dump(state)
    return "pickle"


def decode_payload(payload: bytes, codec_name: str) -> Any:
    """Decode a verified snapshot payload according to its header codec."""
    if codec_name == "pickle":
        return pickle.loads(payload)
    if codec_name == "raw-bytes":
        return payload
    if codec_name == "raw-bytearray":
        return bytearray(payload)
    if codec_name == "raw-memoryview":
        return memoryview(payload)
    raise SnapshotFormatError(f"unknown snapshot codec {codec_name!r}")


class SnapshotStore:
    """Filesystem layout, atomic writes, scanning, validation and rotation."""

    def __init__(self, directory: str | Path, *, keep_snapshots: int = 20) -> None:
        self.directory = Path(directory)
        self.keep_snapshots = max(1, int(keep_snapshots))
        self._lock = threading.RLock()

    @property
    def manual_path(self) -> Path:
        return self.directory / MANUAL_SAVE_NAME

    def prepare(self) -> None:
        """Create the directory and remove files left by crashed writes."""
        self.directory.mkdir(parents=True, exist_ok=True)
        for temporary in self.directory.glob(f"{SNAPSHOT_PREFIX}*.snap{TMP_SUFFIX}"):
            with contextlib.suppress(OSError):
                temporary.unlink()
        manual_tmp = self.directory / f"{MANUAL_SAVE_NAME}{TMP_SUFFIX}"
        with contextlib.suppress(OSError):
            manual_tmp.unlink()

    def list_files(self) -> list[Path]:
        """Return session snapshot files, newest sequence first."""
        paths = [
            path
            for path in self.directory.glob(f"{SNAPSHOT_PREFIX}*{SNAPSHOT_SUFFIX}")
            if path.is_file()
        ]

        def sort_key(path: Path) -> tuple[int, int]:
            match = _FILENAME_RE.match(path.name)
            if match:
                return int(match.group(1)), int(match.group(2))
            return -1, int(path.stat().st_mtime_ns)

        return sorted(paths, key=sort_key, reverse=True)

    def next_seq(self) -> int:
        sequences = []
        for path in self.list_files():
            match = _FILENAME_RE.match(path.name)
            if match:
                sequences.append(int(match.group(1)))
        return (max(sequences) + 1) if sequences else 1

    def read_header(self, path: Path) -> dict[str, Any]:
        with path.open("rb") as handle:
            block = handle.read(HEADER_BLOCK)
        return parse_header_block(block)

    def capture(
        self,
        state: Any,
        trigger_event: str,
        *,
        revision: int | None = None,
        manual: bool = False,
    ) -> CaptureArtifact:
        """Write a complete temp snapshot and return its pending artifact."""
        with self._lock:
            self.directory.mkdir(parents=True, exist_ok=True)
            created_ns = time.time_ns()
            if manual:
                seq = 0
                final_name = MANUAL_SAVE_NAME
            else:
                seq = self.next_seq()
                final_name = f"{SNAPSHOT_PREFIX}{seq:012d}_{created_ns}{SNAPSHOT_SUFFIX}"
            tmp_path = self.directory / f"{final_name}{TMP_SUFFIX}"
            header: dict[str, Any] = {
                "format": FORMAT_NAME,
                "version": FORMAT_VERSION,
                "kind": "manual" if manual else "session",
                "seq": seq,
                "created_at": time.time(),
                "created_ns": created_ns,
                "trigger": str(trigger_event)[:128],
                "codec": "pending",
                "revision": revision,
                "payload_length": 0,
                "crc32": "00000000",
                "marker_status": MarkerStatus.PENDING.value,
            }
            try:
                with tmp_path.open("wb") as handle:
                    handle.write(encode_header_block(header))
                    sink = _CrcSink(handle)
                    codec_name = stream_state_payload(state, sink)
                    sink.flush()
                header["codec"] = codec_name
                header["payload_length"] = sink.length
                header["crc32"] = f"{sink.crc:08x}"
                return CaptureArtifact(
                    tmp_path=tmp_path,
                    final_path=self.directory / final_name,
                    header=header,
                    crc32=sink.crc,
                    payload_length=sink.length,
                    codec_name=codec_name,
                    seq=seq,
                )
            except BaseException:
                with contextlib.suppress(OSError):
                    tmp_path.unlink()
                raise

    def inspect(self, path: Path) -> InspectedSnapshot:
        """Validate magic/header/size/CRC of a snapshot file."""
        header = self.read_header(path)
        payload_length = int(header["payload_length"])
        expected_size = HEADER_BLOCK + payload_length
        actual_size = path.stat().st_size
        if actual_size != expected_size:
            raise SnapshotCorruptError(
                f"{path.name}: size mismatch (expected {expected_size}, got {actual_size})"
            )
        crc = 0
        remaining = payload_length
        with path.open("rb") as handle:
            handle.seek(HEADER_BLOCK)
            while remaining > 0:
                chunk = handle.read(min(_CHUNK_SIZE, remaining))
                if not chunk:
                    raise SnapshotCorruptError(f"{path.name}: truncated payload")
                crc = zlib.crc32(chunk, crc)
                remaining -= len(chunk)
        if f"{crc:08x}" != str(header.get("crc32")):
            raise SnapshotCorruptError(f"{path.name}: CRC-32 consistency marker mismatch")
        return InspectedSnapshot(path=path, header=header, crc32=crc)

    def load_payload(self, inspected: InspectedSnapshot) -> Any:
        """Read and decode the payload of an inspected (verified) snapshot."""
        payload_length = int(inspected.header["payload_length"])
        with inspected.path.open("rb") as handle:
            handle.seek(HEADER_BLOCK)
            payload = handle.read(payload_length)
        return decode_payload(payload, str(inspected.header.get("codec", "pickle")))

    def remove(self, path: Path) -> None:
        with contextlib.suppress(OSError):
            path.unlink()

    def prune(self, keep: int | None = None) -> int:
        """Delete oldest session snapshots beyond ``keep`` newest files."""
        limit = self.keep_snapshots if keep is None else max(1, int(keep))
        removed = 0
        for old_path in self.list_files()[limit:]:
            self.remove(old_path)
            removed += 1
        return removed


class SessionSnapshotManager:
    """Coordinate periodic/event captures and validated crash recovery.

    Args:
        snapshot_dir: Directory for snapshot files and the table. Defaults to
            ``$ARCADE_SESSION_DIR`` or ``~/.arcade/session_snapshots``.
        state: A fixed state object captured directly. Prefer
            ``state_provider`` for live game state.
        state_provider: Zero-argument callable returning the current state.
        state_validator: Optional ``callable(state) -> bool`` used during
            recovery for semantic consistency checks.
        revision_provider: Optional callable returning a monotonic state
            revision. When the revision changes while a capture is streaming,
            the snapshot is rejected as torn.
        state_lock: Optional ``threading.Lock``/``RLock`` held while reading
            and serializing state. Game mutations should take the same lock.
        periodic_interval: Seconds between frame-driven periodic snapshots
            via :meth:`update`. ``None`` disables periodic capture.
        keep_snapshots: Number of newest session snapshot files to retain.
        manual_save_path: Path of the game's last manual save. Defaults to
            ``snapshot_dir/manual_save.snap``.
        manual_loader: Optional callable returning the manual save state,
            used when the game keeps its own manual save format.
        default_state: State used when every recovery source fails.
        default_state_provider: Callable producing the default state.
        event_cooldown: Minimum seconds between event-triggered captures.
        logger: Optional logger to use instead of the module logger.
    """

    def __init__(
        self,
        snapshot_dir: str | Path | None = None,
        *,
        state: Any = _UNSET,
        state_provider: Callable[[], Any] | None = None,
        state_validator: Callable[[Any], bool] | None = None,
        revision_provider: Callable[[], int] | None = None,
        state_lock: threading.Lock | threading.RLock | None = None,
        periodic_interval: float | None = 30.0,
        keep_snapshots: int = 20,
        manual_save_path: str | Path | None = None,
        manual_loader: Callable[[], Any] | None = None,
        default_state: Any = _UNSET,
        default_state_provider: Callable[[], Any] | None = None,
        event_cooldown: float = 0.0,
        logger: logging.Logger | None = None,
    ) -> None:
        if snapshot_dir is None:
            snapshot_dir = os.environ.get(
                ARCADE_SESSION_DIR_ENV,
                str(Path.home() / ".arcade" / "session_snapshots"),
            )
        self.directory = Path(snapshot_dir)
        self.store = SnapshotStore(self.directory, keep_snapshots=keep_snapshots)
        self.table = SnapshotTable(self.directory)

        self._state = state
        self._state_provider = state_provider
        self._state_validator = state_validator
        self._revision_provider = revision_provider
        self._state_lock = state_lock

        self._periodic_interval = (
            None if periodic_interval is None else max(0.0, float(periodic_interval))
        )
        self._periodic_accum = 0.0

        self._manual_path = (
            Path(manual_save_path) if manual_save_path is not None else self.store.manual_path
        )
        self._manual_loader = manual_loader
        self._default_state = default_state
        self._default_state_provider = default_state_provider
        self._event_cooldown = max(0.0, float(event_cooldown))
        self._last_event_at = 0.0

        self._log = logger or LOG
        self._lock = threading.RLock()
        self._closed = False
        self._background_thread: threading.Thread | None = None
        self._background_stop: threading.Event | None = None

        self.store.prepare()
        self._reconcile_table()

    @property
    def records(self) -> list[SnapshotRecord]:
        """The snapshot table rows (the four-column trace)."""
        return self.table.rows

    @property
    def rows(self) -> list[SnapshotRecord]:
        return self.table.rows

    @property
    def snapshot_table(self) -> SnapshotTable:
        """The :class:`SnapshotTable` backing this manager."""
        return self.table

    def __enter__(self) -> SessionSnapshotManager:
        return self

    def __exit__(self, exc_type: Any, exc: Any, traceback: Any) -> None:
        self.close()

    def close(self) -> None:
        """Stop the optional background thread. No files are closed."""
        self.stop_background()
        self._closed = True

    def _provide_state(self, override: Any = _UNSET) -> Any:
        if override is not _UNSET:
            return override
        if self._state_provider is not None:
            return self._state_provider()
        if self._state is not _UNSET:
            return self._state
        return None

    def _read_revision(self) -> int | None:
        if self._revision_provider is None:
            return None
        try:
            return int(self._revision_provider())
        except Exception as exc:  # pragma: no cover - defensive
            self._log.debug("revision provider failed: %s", exc)
            return None

    def _reconcile_table(self) -> None:
        missing: list[SnapshotRecord] = []
        for path in self.store.list_files():
            if self.table.get(path.name) is not None:
                continue
            try:
                header = self.store.read_header(path)
            except SnapshotError:
                continue
            marker = ConsistencyMarker(
                status=str(header.get("marker_status", MarkerStatus.UNKNOWN.value)),
                checksum=str(header.get("crc32", "")),
                payload_length=int(header.get("payload_length", 0) or 0),
                revision=header.get("revision"),
                format_version=int(header.get("version", FORMAT_VERSION)),
            ).encode()
            missing.append(
                SnapshotRecord(
                    snapshot=path.name,
                    trigger_event=str(header.get("trigger", "")),
                    consistency_marker=marker,
                    seq=int(header.get("seq", 0) or 0),
                    created_at=float(header.get("created_at", 0.0) or 0.0),
                    size_bytes=path.stat().st_size,
                )
            )
        if self.store.manual_path.exists() and self.table.get(MANUAL_SAVE_NAME) is None:
            missing.append(
                SnapshotRecord(
                    snapshot=MANUAL_SAVE_NAME,
                    trigger_event=TRIGGER_MANUAL,
                    consistency_marker=ConsistencyMarker(
                        status=MarkerStatus.UNKNOWN.value
                    ).encode(),
                    size_bytes=self.store.manual_path.stat().st_size,
                )
            )
        added = self.table.reconcile_missing(missing)
        if added:
            self._log.info("Reconciled %d snapshot(s) missing from the ledger", added)

    def _capture(
        self,
        trigger_event: str,
        *,
        state_override: Any = _UNSET,
        manual: bool = False,
    ) -> CaptureResult:
        started = time.perf_counter()
        with self._lock:
            if self._closed:
                return CaptureResult(
                    ok=False,
                    status=CAPTURE_STATUS_FAILED,
                    trigger_event=trigger_event,
                    error="session snapshot manager is closed",
                    elapsed_ms=(time.perf_counter() - started) * 1000.0,
                )
            try:
                state = self._provide_state(state_override)
            except Exception as exc:
                return CaptureResult(
                    ok=False,
                    status=CAPTURE_STATUS_FAILED,
                    trigger_event=trigger_event,
                    error=f"state provider failed: {type(exc).__name__}: {exc}",
                    elapsed_ms=(time.perf_counter() - started) * 1000.0,
                )

            artifact: CaptureArtifact | None = None
            revision_before: int | None = None
            revision_after: int | None = None
            try:
                lock_context = (
                    self._state_lock if self._state_lock is not None else contextlib.nullcontext()
                )
                with lock_context:
                    revision_before = self._read_revision()
                    artifact = self.store.capture(
                        state,
                        trigger_event,
                        revision=revision_before,
                        manual=manual,
                    )
                    revision_after = self._read_revision()

                if (
                    revision_before is not None
                    and revision_after is not None
                    and revision_before != revision_after
                ):
                    artifact.rewrite_header(MarkerStatus.TORN.value)
                    artifact.discard()
                    marker_text = ConsistencyMarker(
                        status=MarkerStatus.TORN.value,
                        checksum=f"{artifact.crc32:08x}",
                        payload_length=artifact.payload_length,
                        revision=revision_after,
                    ).encode()
                    record = SnapshotRecord(
                        snapshot=artifact.final_path.name,
                        trigger_event=trigger_event,
                        consistency_marker=marker_text,
                        recovery_result=RECOVERY_DISCARDED_TORN,
                        seq=artifact.seq,
                        created_at=time.time(),
                        size_bytes=artifact.payload_length,
                        detail="state revision changed during capture; snapshot rejected",
                    )
                    self.table.add(record)
                    return CaptureResult(
                        ok=False,
                        status=CAPTURE_STATUS_TORN,
                        trigger_event=trigger_event,
                        record=record,
                        elapsed_ms=(time.perf_counter() - started) * 1000.0,
                        error="state changed while the snapshot was being written",
                    )

                marker_obj = ConsistencyMarker(
                    status=MarkerStatus.CONSISTENT.value,
                    checksum=f"{artifact.crc32:08x}",
                    payload_length=artifact.payload_length,
                    revision=revision_before,
                )
                artifact.rewrite_header(MarkerStatus.CONSISTENT.value)
                path = artifact.commit()
                record = SnapshotRecord(
                    snapshot=path.name,
                    trigger_event=trigger_event,
                    consistency_marker=marker_obj.encode(),
                    recovery_result="",
                    seq=artifact.seq,
                    created_at=time.time(),
                    size_bytes=path.stat().st_size,
                )
                self.table.add(record)
                if not manual:
                    self.store.prune()
                elapsed_ms = (time.perf_counter() - started) * 1000.0
                self._log.debug(
                    "Snapshot %s for %r captured in %.1f ms (%d bytes)",
                    path.name,
                    trigger_event,
                    elapsed_ms,
                    record.size_bytes,
                )
                return CaptureResult(
                    ok=True,
                    status=CAPTURE_STATUS_OK,
                    trigger_event=trigger_event,
                    record=record,
                    path=path,
                    elapsed_ms=elapsed_ms,
                )
            except Exception as exc:
                self._log.warning(
                    "Snapshot capture for trigger %r failed: %s: %s",
                    trigger_event,
                    type(exc).__name__,
                    exc,
                    exc_info=True,
                )
                return CaptureResult(
                    ok=False,
                    status=CAPTURE_STATUS_FAILED,
                    trigger_event=trigger_event,
                    error=f"{type(exc).__name__}: {exc}",
                    elapsed_ms=(time.perf_counter() - started) * 1000.0,
                )

    def take_snapshot(
        self,
        trigger_event: str = TRIGGER_MANUAL,
        *,
        state: Any = _UNSET,
    ) -> SnapshotRecord | None:
        """Capture a snapshot and return its table row.

        Returns the :class:`SnapshotRecord` for the published snapshot, or the
        torn-rejection row when a concurrent write was detected. Returns
        ``None`` when serialization/publishing failed; the failure is logged
        and available through :meth:`try_take_snapshot`.
        """
        result = self._capture(trigger_event, state_override=state)
        return result.record

    #: Common aliases for the primary capture entry point.
    save_snapshot = take_snapshot
    capture_snapshot_now = take_snapshot

    def try_take_snapshot(
        self,
        trigger_event: str = TRIGGER_MANUAL,
        *,
        state: Any = _UNSET,
    ) -> CaptureResult:
        """Capture a snapshot without raising; always returns a result."""
        return self._capture(trigger_event, state_override=state)

    def save_manual(self, state: Any = _UNSET) -> SnapshotRecord | None:
        """Write the in-library manual save fallback (same validated format)."""
        result = self._capture(TRIGGER_MANUAL, state_override=state, manual=True)
        return result.record

    def notify_event(self, event_name: str, *, force: bool = False) -> SnapshotRecord | None:
        """Trigger a snapshot from a key/game event (e.g. ``"level_complete"``)."""
        name = str(event_name)
        now = time.monotonic()
        if (
            self._event_cooldown > 0.0
            and not force
            and self._last_event_at > 0.0
            and now - self._last_event_at < self._event_cooldown
        ):
            return None
        self._last_event_at = now
        result = self._capture(name)
        return result.record

    #: Aliases for event-driven capture.
    record_event = notify_event
    on_event = notify_event
    snapshot_event = notify_event

    def update(self, delta_time: float) -> None:
        """Drive periodic snapshots from the game loop's ``on_update(dt)``."""
        if self._periodic_interval is None or self._closed:
            return
        try:
            delta = max(0.0, float(delta_time))
        except (TypeError, ValueError):
            return
        with self._lock:
            self._periodic_accum += delta
            ticks = 0
            while self._periodic_accum >= self._periodic_interval and ticks < 8:
                self._periodic_accum -= self._periodic_interval
                ticks += 1
                self._capture(TRIGGER_PERIODIC)
            if ticks >= 8:
                self._periodic_accum = 0.0

    def start_background(self, interval: float | None = None) -> None:
        """Start a daemon thread that captures periodic snapshots.

        Frame-driven :meth:`update` is recommended because game state usually
        lives on the main thread; the background loop is safe when a
        ``state_lock`` is provided.
        """
        if interval is not None:
            self._periodic_interval = max(0.01, float(interval))
        if self._background_thread is not None and self._background_thread.is_alive():
            return
        self._background_stop = threading.Event()
        self._background_thread = threading.Thread(
            target=self._background_loop,
            name="arcade-session-snapshot",
            daemon=True,
        )
        self._background_thread.start()

    def stop_background(self, timeout: float = 2.0) -> None:
        if self._background_stop is not None:
            self._background_stop.set()
        thread = self._background_thread
        if thread is not None and thread is not threading.current_thread():
            thread.join(timeout=timeout)
        self._background_thread = None
        self._background_stop = None

    def _background_loop(self) -> None:
        stop_event = self._background_stop
        interval = self._periodic_interval or 30.0
        while stop_event is not None and not stop_event.wait(max(0.01, interval)):
            try:
                self._capture(TRIGGER_PERIODIC)
            except Exception as exc:  # pragma: no cover - defensive loop guard
                self._log.warning("Background snapshot failed: %s", exc)

    def recover(self) -> RecoveryResult:
        """Validate candidates and recover the newest usable state.

        Cascade order: newest session snapshot -> older valid snapshots ->
        the last manual save -> configured default state -> structured
        failure. Every decision is written to the table's recovery column.
        """
        with self._lock:
            self.store.prepare()
            self._reconcile_table()
            candidates = self.store.list_files()
            skipped: list[dict[str, str]] = []

            for index, path in enumerate(candidates):
                name = path.name
                try:
                    inspected = self.store.inspect(path)
                except SnapshotCorruptError as exc:
                    reason = f"{type(exc).__name__}: {exc}"
                    self.table.update_recovery(name, RECOVERY_CORRUPT_SKIPPED, reason)
                    skipped.append({"snapshot": name, "reason": reason})
                    continue

                try:
                    state = self.store.load_payload(inspected)
                except Exception as exc:
                    reason = f"{type(exc).__name__}: {exc}"
                    self.table.update_recovery(name, RECOVERY_DECODE_FAILED, reason)
                    skipped.append({"snapshot": name, "reason": reason})
                    continue

                if not self._state_is_valid(state):
                    reason = "state_validator rejected the restored state"
                    self.table.update_recovery(name, RECOVERY_SEMANTIC_INVALID, reason)
                    skipped.append({"snapshot": name, "reason": reason})
                    continue

                if index == 0:
                    status = RecoveryStatus.RECOVERED_SNAPSHOT
                    result_value = RECOVERY_RECOVERED
                    detail = ""
                else:
                    status = RecoveryStatus.RECOVERED_OLDER_SNAPSHOT
                    result_value = RECOVERY_RECOVERED_OLDER
                    detail = f"newer candidate(s) invalid: {len(skipped)} skipped"
                self.table.update_recovery(name, result_value, detail or None)
                record = self.table.get(name)
                return RecoveryResult(
                    status=status,
                    state=state,
                    record=record,
                    source=str(path),
                    candidates_checked=len(candidates),
                    skipped=skipped,
                    detail=detail,
                )

            return self._recover_fallback(skipped, len(candidates))

    def restore(self) -> Any:
        """Recover and return the state directly.

        Raises :class:`SnapshotRecoveryError` when every recovery source fails.
        """
        outcome = self.recover()
        if not outcome.ok:
            raise SnapshotRecoveryError(outcome.detail or "no recoverable session state")
        return outcome.state

    #: Convenience alias matching common save/load naming.
    load_state = restore
    restore_session = restore

    def _state_is_valid(self, state: Any) -> bool:
        if self._state_validator is None:
            return True
        try:
            return bool(self._state_validator(state))
        except Exception as exc:
            self._log.warning("state validator raised: %s", exc)
            return False

    def _recover_fallback(
        self,
        skipped: list[dict[str, str]],
        candidates_checked: int,
    ) -> RecoveryResult:
        if self._manual_loader is not None:
            try:
                state = self._manual_loader()
                if self._state_is_valid(state):
                    return self._fallback_manual_result(
                        state,
                        source="manual_loader",
                        label="manual_loader",
                        marker=ConsistencyMarker(
                            status=MarkerStatus.UNKNOWN.value,
                            checksum="external-loader",
                            algorithm="callable",
                        ).encode(),
                        skipped=skipped,
                        candidates_checked=candidates_checked,
                    )
                skipped.append({"snapshot": "manual_loader", "reason": "validator rejected"})
            except Exception as exc:
                skipped.append(
                    {"snapshot": "manual_loader", "reason": f"{type(exc).__name__}: {exc}"}
                )

        if self._manual_path.exists():
            try:
                state, marker_text, label = self._load_manual_file()
                if self._state_is_valid(state):
                    return self._fallback_manual_result(
                        state,
                        source=str(self._manual_path),
                        label=label,
                        marker=marker_text,
                        skipped=skipped,
                        candidates_checked=candidates_checked,
                    )
                skipped.append({"snapshot": label, "reason": "validator rejected manual save"})
            except Exception as exc:
                skipped.append(
                    {"snapshot": str(self._manual_path), "reason": f"{type(exc).__name__}: {exc}"}
                )

        if self._default_state_provider is not None:
            try:
                default_state = self._default_state_provider()
            except Exception as exc:
                skipped.append(
                    {"snapshot": "default_state_provider", "reason": f"{type(exc).__name__}: {exc}"}
                )
                default_state = _UNSET
            if default_state is not _UNSET and self._state_is_valid(default_state):
                return self._fallback_default_result(default_state, skipped, candidates_checked)

        if self._default_state is not _UNSET and self._state_is_valid(self._default_state):
            return self._fallback_default_result(self._default_state, skipped, candidates_checked)

        record = SnapshotRecord(
            snapshot="-",
            trigger_event=TRIGGER_STARTUP,
            consistency_marker=ConsistencyMarker(status=MarkerStatus.UNKNOWN.value).encode(),
            recovery_result=RECOVERY_FAILED,
            detail="no valid session snapshot, manual save or default state",
        )
        self.table.add(record)
        return RecoveryResult(
            status=RecoveryStatus.FAILED,
            state=None,
            record=record,
            candidates_checked=candidates_checked,
            skipped=skipped,
            detail="; ".join(item["reason"] for item in skipped) or "no recovery source available",
        )

    def _load_manual_file(self) -> tuple[Any, str, str]:
        path = self._manual_path
        with path.open("rb") as handle:
            prefix = handle.read(len(MAGIC_PREFIX))
        if prefix == MAGIC_PREFIX:
            inspected = self.store.inspect(path)
            state = self.store.load_payload(inspected)
            marker = ConsistencyMarker(
                status=str(inspected.header.get("marker_status", MarkerStatus.CONSISTENT.value)),
                checksum=str(inspected.header.get("crc32", "")),
                payload_length=int(inspected.header.get("payload_length", 0) or 0),
                revision=inspected.header.get("revision"),
                format_version=int(inspected.header.get("version", FORMAT_VERSION)),
            ).encode()
            return state, marker, path.name

        payload = path.read_bytes()
        state = pickle.loads(payload)
        marker = ConsistencyMarker(
            status=MarkerStatus.UNKNOWN.value,
            checksum=f"pickle:{zlib.crc32(payload) & 0xFFFFFFFF:08x}",
            algorithm="external-pickle",
            payload_length=len(payload),
        ).encode()
        return state, marker, str(path)

    def _fallback_manual_result(
        self,
        state: Any,
        *,
        source: str,
        label: str,
        marker: str,
        skipped: list[dict[str, str]],
        candidates_checked: int,
    ) -> RecoveryResult:
        existing = self.table.get(label) or self.table.get(MANUAL_SAVE_NAME)
        if existing is not None:
            self.table.update_recovery(existing.snapshot, RECOVERY_FALLBACK_MANUAL, source)
            record = self.table.get(existing.snapshot)
        else:
            record = self.table.add(
                SnapshotRecord(
                    snapshot=label,
                    trigger_event=TRIGGER_MANUAL,
                    consistency_marker=marker,
                    recovery_result=RECOVERY_FALLBACK_MANUAL,
                    detail=source,
                )
            )
        return RecoveryResult(
            status=RecoveryStatus.FALLBACK_MANUAL_SAVE,
            state=state,
            record=record,
            source=source,
            candidates_checked=candidates_checked,
            skipped=skipped,
            detail="all session snapshots invalid; restored last manual save",
        )

    def _fallback_default_result(
        self,
        state: Any,
        skipped: list[dict[str, str]],
        candidates_checked: int,
    ) -> RecoveryResult:
        record = self.table.add(
            SnapshotRecord(
                snapshot="default_state",
                trigger_event=TRIGGER_STARTUP,
                consistency_marker=ConsistencyMarker(
                    status=MarkerStatus.UNKNOWN.value,
                    algorithm="default",
                ).encode(),
                recovery_result=RECOVERY_FALLBACK_DEFAULT,
                detail="manual save unavailable; using configured default state",
            )
        )
        return RecoveryResult(
            status=RecoveryStatus.FALLBACK_DEFAULT_STATE,
            state=state,
            record=record,
            source="default_state",
            candidates_checked=candidates_checked,
            skipped=skipped,
            detail="session snapshots and manual save unavailable; degraded to default state",
        )


#: Shorter alias for callers that prefer ``SnapshotManager``.
SnapshotManager = SessionSnapshotManager


class ArcadeSnapshotHook:
    """Bridge a :class:`SessionSnapshotManager` to an Arcade window or view.

    The hook wraps ``on_update`` (drives periodic snapshots) and
    ``on_key_press`` (triggers event snapshots for configured key symbols)
    while always chaining to the original handlers, so game behavior is
    preserved. Works with any duck-typed object exposing those methods.
    """

    def __init__(
        self,
        manager: SessionSnapshotManager,
        *,
        key_events: dict[int, str] | None = None,
    ) -> None:
        self.manager = manager
        self.key_events: dict[int, str] = dict(key_events or {})
        self._originals: list[tuple[str, Any, Any]] = []

    def update(self, delta_time: float) -> None:
        self.manager.update(delta_time)

    def handle_key_press(self, symbol: int, modifiers: int = 0) -> None:
        event_name = self.key_events.get(int(symbol))
        if event_name is not None:
            self.manager.notify_event(event_name)

    def install(self, target: Any) -> ArcadeSnapshotHook:
        self._wrap(target, "on_update", self._make_update_wrapper)
        self._wrap(target, "on_key_press", self._make_key_press_wrapper)
        return self

    def uninstall(self) -> None:
        for attr_name, target, original in reversed(self._originals):
            with contextlib.suppress(Exception):
                setattr(target, attr_name, original)
        self._originals.clear()

    def _wrap(
        self,
        target: Any,
        attr_name: str,
        factory: Callable[..., Callable[..., Any]],
    ) -> None:
        original = getattr(target, attr_name, None)
        if not callable(original):
            return
        setattr(target, attr_name, factory(original))
        self._originals.append((attr_name, target, original))

    def _make_update_wrapper(self, original: Callable[..., Any]) -> Callable[..., Any]:
        hook = self

        def wrapper(delta_time: float, *args: Any, **kwargs: Any) -> Any:
            result = original(delta_time, *args, **kwargs)
            hook.update(delta_time)
            return result

        wrapper.__name__ = "on_update"
        return wrapper

    def _make_key_press_wrapper(self, original: Callable[..., Any]) -> Callable[..., Any]:
        hook = self

        def wrapper(symbol: int, modifiers: int = 0, *args: Any, **kwargs: Any) -> Any:
            result = original(symbol, modifiers, *args, **kwargs)
            hook.handle_key_press(symbol, modifiers)
            return result

        wrapper.__name__ = "on_key_press"
        return wrapper


def default_arcade_key_events() -> dict[int, str]:
    """Map common Arcade key constants to named snapshot events.

    Returns an empty mapping if ``arcade.key`` cannot be imported (for example
    in a headless unit-test environment).
    """
    try:
        from arcade import key as arcade_key
    except Exception:
        return {}

    mapping: dict[int, str] = {}
    for attribute, event_name in (
        ("F5", "key_checkpoint"),
        ("F9", "key_manual_save"),
        ("F12", "key_debug_snapshot"),
    ):
        symbol = getattr(arcade_key, attribute, None)
        if symbol is not None:
            mapping[int(symbol)] = event_name
    return mapping


def attach_arcade_window(
    window: Any,
    snapshot_dir: str | Path | None = None,
    *,
    key_events: dict[int, str] | None = None,
    manager: SessionSnapshotManager | None = None,
    **manager_kwargs: Any,
) -> ArcadeSnapshotHook:
    """Create a manager (or use ``manager``) and install an event hook on it.

    ``window`` may be an :class:`arcade.Window`, an :class:`arcade.View` or
    any object with ``on_update``/``on_key_press`` methods.
    """
    active_manager = manager or create_snapshot_manager(snapshot_dir, **manager_kwargs)
    hook = ArcadeSnapshotHook(
        active_manager,
        key_events=key_events if key_events is not None else default_arcade_key_events(),
    )
    hook.install(window)
    return hook


def create_snapshot_manager(
    snapshot_dir: str | Path | None = None,
    **kwargs: Any,
) -> SessionSnapshotManager:
    """Create a :class:`SessionSnapshotManager`."""
    return SessionSnapshotManager(snapshot_dir, **kwargs)


def capture_snapshot(
    state: Any,
    snapshot_dir: str | Path | None = None,
    trigger_event: str = TRIGGER_MANUAL,
    **kwargs: Any,
) -> SnapshotRecord | None:
    """Convenience one-shot snapshot capture (manager is closed afterwards)."""
    manager = create_snapshot_manager(snapshot_dir, state=state, **kwargs)
    try:
        return manager.take_snapshot(trigger_event)
    finally:
        manager.close()


def recover_session(
    snapshot_dir: str | Path | None = None,
    **kwargs: Any,
) -> RecoveryResult:
    """Convenience one-shot recovery (manager is closed afterwards)."""
    manager = create_snapshot_manager(snapshot_dir, **kwargs)
    try:
        return manager.recover()
    finally:
        manager.close()


def read_snapshot_table(directory: str | Path) -> list[dict[str, str]]:
    """Read the four-column ``snapshot_table.csv`` as a list of dictionaries.

    Returns an empty list when no table has been written yet.
    """
    csv_path = Path(directory) / TABLE_CSV_NAME
    if not csv_path.exists():
        return []
    with csv_path.open("r", encoding="utf-8", newline="") as handle:
        return list(csv.DictReader(handle))
