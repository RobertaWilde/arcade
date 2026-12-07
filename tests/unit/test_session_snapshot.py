"""Tests for the session snapshot / recovery subsystem.

Coverage maps directly to the required boundaries:

* periodic + key/event-triggered collection and the four-column table;
* recovery consistency validation and newest-valid selection;
* state written while a snapshot is being captured (torn detection +
  concurrent mutation hammer);
* corrupted snapshots (bad magic, flipped bytes, truncation);
* restoring an older snapshot when newer candidates are invalid;
* consecutive crashes (temp files, publish-without-ledger, repeated cycles);
* recovery failure degradation (manual save -> default -> structured failure);
* the 100 MiB / 200 ms performance gate.
"""

from __future__ import annotations

import csv
import threading
import time
from pathlib import Path

import pytest

from arcade.session_snapshot import (
    HEADER_BLOCK,
    LEDGER_NAME,
    MANUAL_SAVE_NAME,
    TABLE_CSV_NAME,
    ArcadeSnapshotHook,
    CaptureStatus,
    ConsistencyMarker,
    RecoveryStatus,
    SnapshotCorruptError,
    SnapshotManager,
    SnapshotRecord,
    SnapshotRecoveryError,
    SnapshotStore,
    SnapshotTable,
    SessionSnapshotManager,
    capture_snapshot,
    recover_session,
    default_arcade_key_events,
    read_snapshot_table,
)


# ---------------------------------------------------------------------------
# Table structure and persistence
# ---------------------------------------------------------------------------


def test_table_has_the_four_required_columns(tmp_path: Path) -> None:
    table = SnapshotTable(tmp_path)
    assert table.COLUMNS == (
        "snapshot",
        "trigger_event",
        "consistency_marker",
        "recovery_result",
    )

    record = SnapshotRecord(
        snapshot="snap_0000000001_x.snap",
        trigger_event="level_complete",
        consistency_marker=ConsistencyMarker(checksum="abcd1234").encode(),
        recovery_result="recovered",
    )
    table.add(record)

    with (tmp_path / TABLE_CSV_NAME).open(encoding="utf-8", newline="") as handle:
        reader = csv.reader(handle)
        header = next(reader)
        rows = list(reader)
    assert header == [
        "snapshot",
        "trigger_event",
        "consistency_marker",
        "recovery_result",
    ]
    assert rows[0][0] == "snap_0000000001_x.snap"
    assert rows[0][1] == "level_complete"
    assert "status=consistent" in rows[0][2]
    assert rows[0][3] == "recovered"

    reloaded = SnapshotTable(tmp_path)
    assert len(reloaded) == 1
    assert reloaded.rows[0].trigger_event == "level_complete"
    marker = ConsistencyMarker.parse(reloaded.rows[0].consistency_marker)
    assert marker.checksum == "abcd1234"

    csv_rows = read_snapshot_table(tmp_path)
    assert csv_rows[0]["snapshot"] == "snap_0000000001_x.snap"
    assert set(csv_rows[0].keys()) == {
        "snapshot",
        "trigger_event",
        "consistency_marker",
        "recovery_result",
    }
    assert read_snapshot_table(tmp_path / "does_not_exist") == []


def test_ledger_torn_last_line_is_tolerated(tmp_path: Path) -> None:
    manager = SessionSnapshotManager(tmp_path, state={"v": 1})
    manager.take_snapshot("manual")
    manager.close()

    with (tmp_path / LEDGER_NAME).open("a", encoding="utf-8") as handle:
        handle.write('{"snapshot": "broken", "trigger_event": "{not json"\n')

    table = SnapshotTable(tmp_path)
    assert len(table.rows) == 1
    assert table.rows[0].snapshot.startswith("snap_")


# ---------------------------------------------------------------------------
# Periodic and event triggered collection
# ---------------------------------------------------------------------------


def test_periodic_capture_driven_by_update(tmp_path: Path) -> None:
    live = {"tick": 0}
    manager = SessionSnapshotManager(
        tmp_path,
        state_provider=lambda: {"tick": live["tick"]},
        periodic_interval=0.05,
    )
    for _ in range(10):
        live["tick"] += 1
        manager.update(0.05)

    rows = manager.table.rows
    assert len(rows) == 10
    assert all(row.trigger_event == "periodic" for row in rows)
    assert all("status=consistent" in row.consistency_marker for row in rows)
    assert len(list(tmp_path.glob("snap_*.snap"))) == 10
    manager.close()


def test_event_and_manual_triggers_record_event_names(tmp_path: Path) -> None:
    manager = SessionSnapshotManager(tmp_path, state={"score": 10})

    event_row = manager.notify_event("level_complete")
    assert event_row is not None
    assert event_row.trigger_event == "level_complete"

    manual_row = manager.take_snapshot("manual_save")
    assert manual_row is not None
    assert manual_row.trigger_event == "manual_save"

    assert manager.record_event("checkpoint_reached").trigger_event == "checkpoint_reached"

    column_rows = manager.table.column_dicts()
    assert [row["trigger_event"] for row in column_rows] == [
        "level_complete",
        "manual_save",
        "checkpoint_reached",
    ]
    assert set(column_rows[0].keys()) == {
        "snapshot",
        "trigger_event",
        "consistency_marker",
        "recovery_result",
    }
    manager.close()


def test_event_cooldown_skips_spam(tmp_path: Path) -> None:
    manager = SessionSnapshotManager(tmp_path, state={"v": 1}, event_cooldown=10.0)
    first = manager.notify_event("pickup")
    second = manager.notify_event("pickup")
    assert first is not None
    assert second is None
    forced = manager.notify_event("pickup", force=True)
    assert forced is not None
    assert len(manager.table.rows) == 2
    manager.close()


def test_background_periodic_thread(tmp_path: Path) -> None:
    manager = SessionSnapshotManager(tmp_path, state={"v": 1})
    manager.start_background(interval=0.02)
    time.sleep(0.25)
    manager.stop_background(timeout=5)
    assert len(list(tmp_path.glob("snap_*.snap"))) >= 2
    assert all(row.trigger_event == "periodic" for row in manager.table.rows)
    manager.close()


# ---------------------------------------------------------------------------
# Recovery happy paths and ordering
# ---------------------------------------------------------------------------


def test_recovery_roundtrip_records_result_in_table(tmp_path: Path) -> None:
    state = {
        "score": 42,
        "items": ["sword", "potion", "shield"],
        "blob": bytes(range(256)) * 64,
        "position": (1.5, 2.5),
        "nested": {"hp": 100, "mana": 50},
    }
    manager = SessionSnapshotManager(tmp_path, state=state)
    record = manager.take_snapshot("checkpoint")
    assert record is not None
    manager.close()

    restored_manager = SessionSnapshotManager(tmp_path)
    outcome = restored_manager.recover()

    assert outcome.status == RecoveryStatus.RECOVERED_SNAPSHOT
    assert outcome.ok
    assert outcome.state == state
    assert outcome.record is not None and outcome.record.snapshot == record.snapshot
    assert restored_manager.table.get(record.snapshot).recovery_result == "recovered"
    restored_manager.close()


def test_recovery_picks_newest_valid_snapshot(tmp_path: Path) -> None:
    current = {"v": 0}
    manager = SessionSnapshotManager(tmp_path, state_provider=lambda: current)
    for index in range(4):
        current = {"v": index}
        manager.take_snapshot(f"event_{index}")
    manager.close()

    restored = SessionSnapshotManager(tmp_path)
    assert restored.restore() == {"v": 3}
    newest = restored.store.list_files()[0].name
    assert restored.table.get(newest).recovery_result == "recovered"
    restored.close()


def test_alias_manager_name_and_module_helpers(tmp_path: Path) -> None:
    assert SnapshotManager is SessionSnapshotManager
    record = capture_snapshot({"ok": True}, tmp_path, "manual")
    assert record is not None and record.trigger_event == "manual"
    outcome = recover_session(tmp_path)
    assert outcome.status == RecoveryStatus.RECOVERED_SNAPSHOT
    assert outcome.state == {"ok": True}


# ---------------------------------------------------------------------------
# Boundary: corrupted snapshots and falling back to older ones
# ---------------------------------------------------------------------------


def _corrupt_payload_byte(path: Path, offset_from_payload: int = 5) -> None:
    data = bytearray(path.read_bytes())
    index = HEADER_BLOCK + offset_from_payload
    data[index] ^= 0xFF
    path.write_bytes(data)


def test_corrupt_newest_snapshot_falls_back_to_older(tmp_path: Path) -> None:
    current = {"v": 0}
    manager = SessionSnapshotManager(tmp_path, state_provider=lambda: current)
    for index in range(3):
        current = {"v": index}
        manager.take_snapshot(f"event_{index}")

    files = manager.store.list_files()
    newest = files[0]
    middle = files[1]
    _corrupt_payload_byte(newest)
    manager.close()

    restored = SessionSnapshotManager(tmp_path)
    outcome = restored.recover()

    assert outcome.status == RecoveryStatus.RECOVERED_OLDER_SNAPSHOT
    assert outcome.state == {"v": 1}
    assert len(outcome.skipped) == 1
    assert outcome.skipped[0]["snapshot"] == newest.name
    assert restored.table.get(newest.name).recovery_result == "corrupt_skipped"
    assert restored.table.get(middle.name).recovery_result == "recovered_older_snapshot"
    restored.close()


def test_bad_magic_and_truncation_are_rejected(tmp_path: Path) -> None:
    store = SnapshotStore(tmp_path)
    good = SessionSnapshotManager(tmp_path, state={"good": True})
    good.take_snapshot("good")
    good.close()

    manager = SessionSnapshotManager(tmp_path, state={"good": True})
    manager.take_snapshot("good_two", state={"good": True, "n": 2})
    manager.close()

    newest_good = store.list_files()[0]
    assert newest_good.name.startswith("snap_000000000002_")
    raw = newest_good.read_bytes()
    newest_good.write_bytes(raw[: len(raw) - 40])
    with pytest.raises(SnapshotCorruptError):
        store.inspect(newest_good)

    bad_magic = tmp_path / "snap_0000000100_000000000000000001.snap"
    bad_magic.write_bytes(b"this is definitely not an arcade snapshot")
    with pytest.raises(SnapshotCorruptError):
        store.inspect(bad_magic)

    manager = SessionSnapshotManager(tmp_path)
    outcome = manager.recover()
    assert outcome.ok
    assert outcome.state == {"good": True}
    assert outcome.status == RecoveryStatus.RECOVERED_OLDER_SNAPSHOT
    manager.close()


def test_semantic_validator_rejects_bad_state(tmp_path: Path) -> None:
    manager = SessionSnapshotManager(
        tmp_path,
        state={"hp": -1},
        state_validator=lambda state: isinstance(state, dict) and state["hp"] >= 0,
    )
    manager.take_snapshot("bad_state")
    manager.close()

    restored = SessionSnapshotManager(
        tmp_path,
        state={"hp": 10},
        state_validator=lambda state: isinstance(state, dict) and state["hp"] >= 0,
        default_state={"hp": 0},
    )
    outcome = restored.recover()
    assert outcome.status == RecoveryStatus.FALLBACK_DEFAULT_STATE
    assert outcome.state == {"hp": 0}
    assert any(item["reason"].startswith("state_validator") for item in outcome.skipped)
    restored.close()


# ---------------------------------------------------------------------------
# Boundary: recovery failure degradation to manual save / default / failure
# ---------------------------------------------------------------------------


def test_all_snapshots_corrupt_degrades_to_manual_save(tmp_path: Path) -> None:
    manual_state = {"manual": True, "slot": 7, "progress": 1234}
    manager = SessionSnapshotManager(tmp_path)
    manual_record = manager.save_manual(manual_state)
    assert manual_record is not None
    manager.take_snapshot("auto_before_crash", state={"auto": True})

    for path in manager.store.list_files():
        _corrupt_payload_byte(path, offset_from_payload=10)
    manager.close()

    restored = SessionSnapshotManager(tmp_path)
    outcome = restored.recover()

    assert outcome.status == RecoveryStatus.FALLBACK_MANUAL_SAVE
    assert outcome.state == manual_state
    assert outcome.record is not None and outcome.record.recovery_result == ("fallback_manual_save")
    assert restored.table.get(MANUAL_SAVE_NAME).recovery_result == "fallback_manual_save"
    restored.close()


def test_external_manual_loader_is_used_as_fallback(tmp_path: Path) -> None:
    manager = SessionSnapshotManager(
        tmp_path,
        manual_loader=lambda: {"external_manual": "yes"},
    )
    outcome = manager.recover()
    assert outcome.status == RecoveryStatus.FALLBACK_MANUAL_SAVE
    assert outcome.state == {"external_manual": "yes"}
    manager.close()


def test_no_recovery_source_reports_failed_and_restore_raises(tmp_path: Path) -> None:
    manager = SessionSnapshotManager(tmp_path)
    outcome = manager.recover()
    assert outcome.status == RecoveryStatus.FAILED
    assert outcome.ok is False
    assert outcome.state is None
    assert manager.table.rows[-1].recovery_result == "failed"

    with pytest.raises(SnapshotRecoveryError):
        manager.restore()
    manager.close()


def test_default_state_provider_degradation(tmp_path: Path) -> None:
    manager = SessionSnapshotManager(
        tmp_path,
        default_state_provider=lambda: {"fresh_game": True, "score": 0},
    )
    outcome = manager.recover()
    assert outcome.status == RecoveryStatus.FALLBACK_DEFAULT_STATE
    assert outcome.state == {"fresh_game": True, "score": 0}
    assert manager.restore() == {"fresh_game": True, "score": 0}
    manager.close()


# ---------------------------------------------------------------------------
# Boundary: state written during snapshot
# ---------------------------------------------------------------------------


def test_revision_guard_rejects_capture_during_mutation(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    revision = {"value": 0}
    manager = SessionSnapshotManager(
        tmp_path,
        state={"v": 1},
        revision_provider=lambda: revision["value"],
    )
    original_capture = manager.store.capture

    def mutate_during_capture(*args: object, **kwargs: object):
        revision["value"] += 1
        return original_capture(*args, **kwargs)

    monkeypatch.setattr(manager.store, "capture", mutate_during_capture)
    result = manager.try_take_snapshot("write_during_snapshot")

    assert result.ok is False
    assert result.status == CaptureStatus.TORN.value
    assert result.record is not None
    assert "status=torn" in result.record.consistency_marker
    assert result.record.recovery_result == "discarded_torn"
    assert list(tmp_path.glob("snap_*.snap")) == []
    assert manager.table.rows[-1].snapshot.endswith(".snap")
    manager.close()


def test_concurrent_state_mutation_never_publishes_bad_snapshot(tmp_path: Path) -> None:
    state: dict[str, object] = {"counter": 0, "items": []}
    manager = SessionSnapshotManager(tmp_path, state_provider=lambda: state)
    stop = threading.Event()
    writer_errors: list[BaseException] = []

    def writer() -> None:
        index = 0
        try:
            while not stop.is_set():
                state["counter"] = index
                items = state["items"]
                assert isinstance(items, list)
                items.append(f"item-{index}")
                if index % 11 == 0:
                    items.clear()
                index += 1
        except BaseException as exc:  # pragma: no cover - surfaced via list
            writer_errors.append(exc)

    thread = threading.Thread(target=writer, daemon=True)
    thread.start()
    results = []
    try:
        for _ in range(40):
            results.append(manager.try_take_snapshot("concurrent_write"))
    finally:
        stop.set()
        thread.join(timeout=10)

    assert thread.is_alive() is False
    assert writer_errors == []
    assert all(isinstance(result, type(results[0])) for result in results)
    published = [result for result in results if result.ok]
    assert published, "at least one snapshot must succeed under contention"

    for path in manager.store.list_files():
        inspected = manager.store.inspect(path)
        decoded = manager.store.load_payload(inspected)
        assert isinstance(decoded, dict)

    outcome = manager.recover()
    assert outcome.ok
    assert isinstance(outcome.state, dict)
    assert isinstance(outcome.state["counter"], int)
    manager.close()


def test_revision_guard_under_real_threaded_writes(tmp_path: Path) -> None:
    state = {"revision": 0, "tick": 0, "buffer": bytearray(4096)}
    manager = SessionSnapshotManager(
        tmp_path,
        state_provider=lambda: state,
        revision_provider=lambda: int(state["revision"]),
        state_lock=threading.RLock(),
    )
    stop = threading.Event()

    def writer() -> None:
        value = 0
        while not stop.is_set():
            value += 1
            with manager._state_lock:  # noqa: SLF001 - test cooperates via same lock
                state["revision"] = value
                state["tick"] = value
                state["buffer"][value % 4096] = value & 0xFF
            time.sleep(0.001)

    thread = threading.Thread(target=writer, daemon=True)
    thread.start()
    try:
        for _ in range(40):
            manager.try_take_snapshot("revision_race")
    finally:
        stop.set()
        thread.join(timeout=5)

    published = [row for row in manager.table.rows if row.recovery_result != "discarded_torn"]
    assert published, "cooperative state lock should allow consistent snapshots"
    for row in manager.table.rows:
        marker = ConsistencyMarker.parse(row.consistency_marker)
        if row.recovery_result == "discarded_torn":
            assert marker.status == "torn"
        else:
            assert marker.status == "consistent"

    for path in manager.store.list_files():
        manager.store.inspect(path)

    outcome = manager.recover()
    assert outcome.ok
    manager.close()


# ---------------------------------------------------------------------------
# Boundary: crashes and consecutive crashes
# ---------------------------------------------------------------------------


def test_crash_leaving_temp_file_is_cleaned_and_recovered(tmp_path: Path) -> None:
    manager = SessionSnapshotManager(tmp_path, state={"before_crash": True})
    manager.take_snapshot("before_crash")
    manager.close()

    leftover = tmp_path / "snap_0000000099_000000000000000001.snap.tmp"
    leftover.write_bytes(b"partial write from a crashed process")

    restarted = SessionSnapshotManager(tmp_path)
    assert not leftover.exists()
    outcome = restarted.recover()
    assert outcome.state == {"before_crash": True}
    restarted.close()


def test_crash_after_replace_before_ledger_is_reconciled(tmp_path: Path) -> None:
    store = SnapshotStore(tmp_path)
    artifact = store.capture({"orphan_snapshot": True}, "crash_between_replace_and_ledger")
    artifact.rewrite_header("consistent")
    path = artifact.commit()
    assert not (tmp_path / LEDGER_NAME).exists()

    manager = SessionSnapshotManager(tmp_path)
    assert manager.table.get(path.name) is not None
    outcome = manager.recover()
    assert outcome.state == {"orphan_snapshot": True}
    assert manager.table.get(path.name).recovery_result == "recovered"
    manager.close()


def test_consecutive_crashes_keep_recovery_working(tmp_path: Path) -> None:
    directory = tmp_path / "crash_cycles"
    directory.mkdir()

    first = SessionSnapshotManager(directory, state_provider=lambda: {"cycle": 1})
    first.take_snapshot("cycle_one")
    first.close()

    (directory / "snap_0000000002_111111111111111111.snap.tmp").write_bytes(b"partial")
    store = SnapshotStore(directory)
    orphan = store.capture({"cycle": 3}, "cycle_three_orphan")
    orphan.rewrite_header("consistent")
    orphan.commit()

    second = SessionSnapshotManager(directory)
    outcome_two = second.recover()
    assert outcome_two.ok
    assert outcome_two.state == {"cycle": 3}
    assert not list(directory.glob("*.tmp"))
    second.close()

    (directory / "snap_0000000004_222222222222222222.snap.tmp").write_bytes(b"partial2")

    third = SessionSnapshotManager(directory)
    outcome_three = third.recover()
    assert outcome_three.state == {"cycle": 3}
    third.take_snapshot("cycle_four", state={"cycle": 4})
    third.close()

    fourth = SessionSnapshotManager(directory)
    outcome_four = fourth.recover()
    assert outcome_four.status == RecoveryStatus.RECOVERED_SNAPSHOT
    assert outcome_four.state == {"cycle": 4}
    assert not list(directory.glob("*.tmp"))

    table = SnapshotTable(directory)
    assert len(table) == 3
    assert all(row.recovery_result or row.trigger_event not in ("",) for row in table.rows)
    with (directory / TABLE_CSV_NAME).open(encoding="utf-8", newline="") as handle:
        assert next(csv.reader(handle)) == list(SnapshotTable.COLUMNS)
    fourth.close()


def test_repeated_recovery_is_idempotent(tmp_path: Path) -> None:
    manager = SessionSnapshotManager(tmp_path, state={"v": 1})
    manager.take_snapshot("once")
    first = manager.recover()
    second = manager.recover()
    assert first.state == {"v": 1}
    assert second.state == {"v": 1}
    assert manager.table.rows[-1].recovery_result == "recovered"
    manager.close()


# ---------------------------------------------------------------------------
# Retention and Arcade integration hook
# ---------------------------------------------------------------------------


def test_rotation_keeps_newest_files_but_table_history(tmp_path: Path) -> None:
    manager = SessionSnapshotManager(tmp_path, keep_snapshots=3)
    for index in range(6):
        manager.take_snapshot("rotate", state={"v": index})

    assert len(list(tmp_path.glob("snap_*.snap"))) == 3
    assert len(manager.table.rows) == 6
    assert manager.restore() == {"v": 5}
    manager.close()


class _FakeWindow:
    def __init__(self) -> None:
        self.update_count = 0
        self.key_presses: list[tuple[int, int]] = []

    def on_update(self, delta_time: float) -> None:
        self.update_count += 1

    def on_key_press(self, symbol: int, modifiers: int) -> None:
        self.key_presses.append((symbol, modifiers))


def test_arcade_hook_chains_handlers_and_triggers_events(tmp_path: Path) -> None:
    window = _FakeWindow()
    manager = SessionSnapshotManager(tmp_path, periodic_interval=0.01)
    hook = ArcadeSnapshotHook(manager, key_events={65474: "f5_checkpoint"})
    hook.install(window)

    for _ in range(3):
        window.on_update(0.01)
    window.on_key_press(65474, 0)
    window.on_key_press(123456, 0)

    assert window.update_count == 3
    assert window.key_presses == [(65474, 0), (123456, 0)]
    events = [row.trigger_event for row in manager.table.rows]
    assert events.count("periodic") == 3
    assert "f5_checkpoint" in events

    hook.uninstall()
    assert hook._originals == []
    window.on_update(0.01)
    assert window.update_count == 4
    manager.close()


def test_default_arcade_key_events_is_a_dict() -> None:
    mapping = default_arcade_key_events()
    assert isinstance(mapping, dict)


# ---------------------------------------------------------------------------
# Performance gate: 100 MiB state snapshot must stay under 200 ms
# ---------------------------------------------------------------------------


def test_100mb_state_snapshot_within_200ms(tmp_path: Path) -> None:
    state = {
        "player": "tester",
        "level": 7,
        "position": (1234.5, 678.9),
        "inventory": [f"item-{index}" for index in range(1000)],
        "blob": b"\x7f" * (100 * 1024 * 1024),
    }
    manager = SessionSnapshotManager(tmp_path, state=state)

    manager.take_snapshot("warmup")

    started = time.perf_counter()
    record = manager.take_snapshot("performance_gate")
    elapsed_ms = (time.perf_counter() - started) * 1000.0

    assert record is not None
    assert record.size_bytes >= 100 * 1024 * 1024
    assert elapsed_ms < 200.0, f"100 MiB snapshot took {elapsed_ms:.1f} ms (budget 200 ms)"

    outcome = manager.recover()
    assert outcome.state == state
    manager.close()


def test_100mb_raw_buffer_snapshot_within_200ms(tmp_path: Path) -> None:
    payload = bytearray(100 * 1024 * 1024)
    manager = SessionSnapshotManager(tmp_path, state=payload)

    started = time.perf_counter()
    record = manager.take_snapshot("raw_performance_gate")
    elapsed_ms = (time.perf_counter() - started) * 1000.0

    assert record is not None
    assert elapsed_ms < 200.0, f"raw 100 MiB snapshot took {elapsed_ms:.1f} ms"
    outcome = manager.recover()
    assert isinstance(outcome.state, bytearray)
    assert outcome.state == payload
    manager.close()
