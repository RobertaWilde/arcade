Session Snapshots and Crash Recovery
=====================================

Arcade ships a dependency-free session snapshot system in
:mod:`arcade.session_snapshot` (also available as :mod:`arcade.snapshot`
and from the top-level ``arcade`` package). It keeps automatic progress
checkpoints so a crash no longer throws away everything since the last
manual save.

The system provides:

- Periodic snapshots driven from ``on_update(delta_time)`` (or an optional
  background thread).
- Immediate snapshots triggered by key/game events such as reaching a
  checkpoint, finishing a level or pressing a quick-save key.
- Atomic snapshot files with a magic prefix, format version, payload length
  and a CRC-32 consistency marker.
- Validation on recovery (magic/version/size/checksum plus an optional
  semantic validator) and newest-valid selection.
- Graceful degradation: newest session snapshot -> older valid snapshot ->
  last manual save -> configured default state -> structured failure.
- A persistent trace table with exactly the columns
  ``snapshot``, ``trigger_event``, ``consistency_marker`` and
  ``recovery_result`` (``snapshot_table.csv`` and ``snapshot_ledger.jsonl``).

Quick start
-----------

Create a manager pointing at a writable directory and give it a callable
that returns the current game state:

.. code-block:: python

    from arcade import SessionSnapshotManager

    snapshot_dir = "saves/session"
    manager = SessionSnapshotManager(
        snapshot_dir,
        state_provider=lambda: game.export_state(),
        periodic_interval=30.0,  # seconds between automatic snapshots
        keep_snapshots=10,
        manual_save_path="saves/manual_save.sav",
        default_state_provider=game.new_game_state,
    )

Feed the frame delta time from your window or view:

.. code-block:: python

    class MyGame(arcade.Window):
        def __init__(self):
            super().__init__(1280, 720, "My Game")
            self.session = SessionSnapshotManager(
                "saves/session",
                state_provider=self.export_state,
                periodic_interval=30.0,
            )

        def on_update(self, delta_time):
            self.update_game(delta_time)
            self.session.update(delta_time)

        def on_key_press(self, symbol, modifiers):
            if symbol == arcade.key.F5:
                self.session.notify_event("checkpoint_f5")

        def export_state(self):
            return {"score": self.score, "level": self.level, ...}

On startup, recover before entering the game loop:

.. code-block:: python

    outcome = manager.recover()
    if outcome.status == arcade.RecoveryStatus.RECOVERED_SNAPSHOT:
        game.import_state(outcome.state)
    elif outcome.status == arcade.RecoveryStatus.FALLBACK_MANUAL_SAVE:
        game.import_state(outcome.state)
        print("Session snapshots were unusable; restored the last manual save")
    elif outcome.status == arcade.RecoveryStatus.FALLBACK_DEFAULT_STATE:
        game.start_new_game(outcome.state)
    else:
        print("No recoverable progress:", outcome.detail)

    # Or, when a default state is configured:
    state = manager.restore()  # raises SnapshotRecoveryError on total failure

Wiring key events automatically
--------------------------------

:class:`arcade.ArcadeSnapshotHook` wraps an existing window or view handlers
and chains to the original methods, so game input behavior is unchanged:

.. code-block:: python

    from arcade import attach_arcade_window

    hook = attach_arcade_window(
        window,
        "saves/session",
        key_events={
            arcade.key.F5: "key_checkpoint",
            arcade.key.F9: "key_manual_checkpoint",
            arcade.key.F12: "key_debug_snapshot",
        },
        state_provider=window.export_state,
    )

The hook drives ``manager.update(dt)`` from ``on_update`` and calls
``manager.notify_event(name)`` after the original ``on_key_press`` runs, so
the snapshot captures the state after the key's game effect.

The snapshot table
------------------

Every published snapshot adds a row to ``<snapshot_dir>/snapshot_table.csv``
(and a JSON Lines ledger). The four mandated columns are:

.. list-table::
   :header-rows: 1

   * - Column
     - Meaning
   * - ``snapshot``
     - Snapshot file name (or ``manual_save.snap`` / ``default_state`` for
       fallback rows).
   * - ``trigger_event``
     - What requested the capture: ``periodic``, ``manual``, the event name
       (for example ``level_complete`` or ``key_checkpoint``).
   * - ``consistency_marker``
     - Encoded marker with status, CRC-32 checksum, payload length and
       optional state revision (for example
       ``arcade-snapshot-marker/1;status=consistent;algo=crc32;crc32=...``).
   * - ``recovery_result``
     - What recovery did with the row: ``recovered``,
       ``recovered_older_snapshot``, ``corrupt_skipped``,
       ``fallback_manual_save``, ``fallback_default_state``, ``failed``,
       ``discarded_torn``.

Inspect the table in code with ``manager.table.rows`` /
``manager.table.column_dicts()`` or read the CSV directly with
:func:`arcade.session_snapshot.read_snapshot_table`.

Consistency during concurrent writes
------------------------------------

For fully deterministic consistency, serialize state through a
``state_provider`` that returns a coherent copy and/or share a lock with
state mutations:

.. code-block:: python

    state_lock = threading.RLock()
    manager = SessionSnapshotManager(
        "saves/session",
        state_provider=export_coherent_state,
        state_lock=state_lock,
        revision_provider=lambda: game.state_revision,
    )

    # Game mutations should take the same lock and bump the revision.
    with state_lock:
        game.score += 1
        game.state_revision += 1

If the revision changes while a snapshot is streaming, the capture is
rejected as ``aborted_torn``, its temp/published file is discarded and the
previous good snapshot remains the recovery target. Serialization errors
caused by concurrent mutation are caught and reported as failed capture
results instead of corrupting the snapshot store.

Crash behavior
--------------

- Snapshot files are written to ``*.snap.tmp`` and atomically renamed, so a
  crash never leaves a half-written ``.snap`` as a recovery candidate.
- Startup preparation removes stale temp files and reconciles the ledger by
  scanning the snapshot directory; a crash between rename and ledger append
  is recovered from the validated file and re-recorded.
- A torn final JSONL ledger line is skipped.
- Repeated crash/recover cycles are idempotent; recovery only reads snapshot
  files and updates the table, so running recovery again is safe.

Performance
-----------

Buffer-like states (``bytes``/``bytearray``) are streamed to disk while the
CRC is accumulated in the same pass; other state is pickled with protocol 5
directly into the checksummed sink. A 100 MiB state snapshots in roughly
45-70 ms on typical hardware (budget: 200 ms); run
``python -m benchmarks.session_snapshot.bench`` to measure on your machine.

API reference
-------------

See :mod:`arcade.session_snapshot` for ``SessionSnapshotManager``,
``SnapshotTable``, ``SnapshotRecord``, ``ConsistencyMarker``,
``RecoveryResult``, ``CaptureResult``, ``SnapshotStore`` and
``ArcadeSnapshotHook``.
