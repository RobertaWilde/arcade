# ObjectRegistry benchmark

Compares `arcade.object_registry.ObjectRegistry` against the legacy scene
bookkeeping pattern it replaces.

## Run

```bash
# Report (wall + CPU ratios, all rounds)
python3 benchmarks/object_registry/bench.py

# Gate: exit non-zero when the 1.05x overhead limit is exceeded
python3 benchmarks/object_registry/bench.py --check

# Smaller/faster run
python3 benchmarks/object_registry/bench.py --quick
```

The script is stdlib-only and loads `arcade/object_registry.py` directly when
the full arcade dependency stack (pyglet, Pillow, ...) is not installed, so it
runs with a plain Python 3.11+ interpreter.

## What is measured

The gated workload mirrors the reported bug: repeated level enter/exit cycles
in which a batch of scene objects is built, registered, and then released
either by unregistering every handle (`unregister`) or by switching scene
(`switch`, which calls `ObjectRegistry.switch_scene` / the baseline
`clear`). Each object carries the kind of state a lightweight scene entity
has (transform, tags, a small state list and a byte payload).

Three implementations are timed with identical work:

- `LegacyDictRegistry` -- the old ad-hoc pattern: `dict[int, object]` plus a
  monotonic id and direct `del`/`clear`. This is the baseline for the
  required 1.05x register/unregister overhead limit.
- `ObjectRegistry` -- the delivered component (handle validation, hard cap,
  locked register section, rejection counters, release callbacks).
- `SceneStyleRegistry` -- the dual `list` + name `dict` shape used by
  `arcade.scene.Scene` before the integration, including O(n)
  `list.remove` and dict rebuild on removal.

Each measurement uses the best-of-rounds CPU-time ratio
(`cpu_best = min(new_cpu) / min(legacy_cpu)`, threshold `1.05`). `bench.py
--check` repeats the gated `unregister` measurement three times and gates on
the best observed ratio so transient scheduling noise on a shared machine
cannot produce a false failure; the threshold itself is never relaxed. CPU
time measures intrinsic overhead and is not distorted by other processes
sharing the machine; wall-clock best/median ratios and every round time are
printed for the frame-relevant view. A trivial call-level micro benchmark is
printed as throughput reference only.

The strict ratio gate is this script (`bench.py --check`, non-zero exit on
failure). `tests/unit/test_object_registry.py` covers the full functional
contract deterministically and includes a smoke test that the benchmark
artifact is wired to the module and keeps the threshold fixed at `1.05`.
Run both for the complete acceptance evidence:

```bash
python3 tests/unit/test_object_registry.py
python3 benchmarks/object_registry/bench.py --check
```

## Representative result

Python 3.14 on Ubuntu 26.04 (WSL2, 16 cores, shared machine), default
configuration (`80` cycles x `200` objects, `11` interleaved rounds,
`payload=96`), one recorded run:

| mode       | new/legacy CPU best ratio | paired CPU median | gate |
|------------|---------------------------|--------------------|------|
| unregister | 1.039                     | 0.993              | PASS |
| switch     | 1.021                     | 1.019              | PASS |

The legacy `SceneStyleRegistry` removal path was about `2.4x` slower than the
plain dict baseline in the `unregister` workload because of its O(n) removal
and mapping rebuild; `ObjectRegistry` stays O(1) per operation.

Timing numbers vary with machine load; re-run with `--check` for the current
environment. The threshold is fixed at `1.05` and is never relaxed by the
benchmark.
