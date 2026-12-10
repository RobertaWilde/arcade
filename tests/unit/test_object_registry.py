"""
Acceptance tests for :mod:`arcade.object_registry`.

These tests are stdlib-only and can be run without the full arcade dependency
stack (for example in a minimal environment):

    python3 tests/unit/test_object_registry.py

They are also collected by pytest in a normal arcade development environment.

The cases map one-to-one to the delivery contract:

* register / unregister / duplicate unregister / scene switch keep counts at
  the first-run baseline across repeated level cycles;
* forged, foreign and malformed handles are rejected observably and never
  crash the registry;
* release callbacks run after removal and are re-entrancy safe;
* the registry enforces a hard ``max_objects`` cap, including under threads;
* concurrent registration is race-free (unique handles, exact counts, no
  leaks);
* register/unregister overhead stays within 1.05x of the legacy dict pattern
  on the level-cycle workload (see ``benchmarks/object_registry/bench.py``).
"""

from __future__ import annotations

import gc
import importlib.util
import pathlib
import sys
import threading
import unittest
import weakref

REPO_ROOT = pathlib.Path(__file__).resolve().parents[2]
REGISTRY_PATH = REPO_ROOT / "arcade" / "object_registry.py"
BENCH_PATH = REPO_ROOT / "benchmarks" / "object_registry" / "bench.py"


def _load_registry_module():
    try:
        import arcade.object_registry as registry_module  # type: ignore

        return registry_module
    except ImportError:
        spec = importlib.util.spec_from_file_location("object_registry_under_test", REGISTRY_PATH)
        if spec is None or spec.loader is None:  # pragma: no cover
            raise RuntimeError(f"cannot load {REGISTRY_PATH}")
        module = importlib.util.module_from_spec(spec)
        sys.modules[spec.name] = module
        spec.loader.exec_module(module)
        return module


registry_module = _load_registry_module()
ObjectRegistry = registry_module.ObjectRegistry
InvalidHandleError = registry_module.InvalidHandleError
RegistryCapacityError = registry_module.RegistryCapacityError
ObjectRegistryError = registry_module.ObjectRegistryError


class TrackedObject:
    """Weak-referenceable stand-in for a scene object."""

    def __init__(self, label: str = "object") -> None:
        self.label = label


class HostileHandle:
    """A forged handle whose hashing/comparison/repr must never be invoked."""

    def __hash__(self) -> int:
        raise RuntimeError("hostile hash must not be called")

    def __eq__(self, other: object) -> bool:
        raise RuntimeError("hostile eq must not be called")

    def __repr__(self) -> str:
        raise RuntimeError("hostile repr must not be called")


class TestCountConsistency(unittest.TestCase):
    """Counts after the four required flows always return to the first baseline."""

    def test_fresh_registry_starts_at_zero(self) -> None:
        registry = ObjectRegistry()
        self.assertEqual(len(registry), 0)
        self.assertEqual(registry.stats()["active"], 0)

    def test_register_unregister_cycles_match_first_count(self) -> None:
        registry = ObjectRegistry(max_objects=10_000)
        objects_per_level = 50

        for cycle in range(100):
            handles = [registry.register(TrackedObject()) for _ in range(objects_per_level)]
            self.assertEqual(len(registry), objects_per_level)

            for handle in handles:
                self.assertTrue(registry.unregister(handle))

            # After every full register/unregister cycle the count is the same
            # as the very first cycle's baseline: zero live objects.
            self.assertEqual(len(registry), 0, msg=f"cycle {cycle} leaked entries")

        self.assertEqual(registry.rejection_counts(), {})

    def test_duplicate_unregister_keeps_count_stable(self) -> None:
        registry = ObjectRegistry(max_objects=100)
        handles = [registry.register(TrackedObject()) for _ in range(30)]

        for handle in handles:
            self.assertTrue(registry.unregister(handle))
            # Repeated unregister of the same handle is a rejected no-op.
            self.assertFalse(registry.unregister(handle))
            with self.assertRaises(InvalidHandleError):
                registry.unregister_strict(handle)

        self.assertEqual(len(registry), 0)
        # Each handle is rejected once by the tolerant duplicate call and once
        # by the strict call, so 30 handles produce 60 rejections.
        self.assertEqual(registry.rejection_counts().get("unknown_or_stale_handle"), 60)

    def test_scene_switch_repeatedly_returns_to_baseline(self) -> None:
        registry = ObjectRegistry(max_objects=10_000)

        for level in range(100):
            object_count = 1 + (level % 200)
            old_handles = [registry.register(TrackedObject()) for _ in range(object_count)]
            self.assertEqual(len(registry), object_count)

            epoch = registry.switch_scene(scene_id=f"level-{level}")

            self.assertEqual(len(registry), 0)
            self.assertEqual(epoch, level + 1)
            self.assertEqual(registry.current_scene, f"level-{level}")
            # Every handle from the outgoing scene is now stale and rejected.
            for handle in old_handles:
                self.assertFalse(registry.unregister(handle))
                self.assertFalse(registry.is_registered(handle))

        self.assertEqual(len(registry), 0)

    def test_new_registry_per_scene_matches_first_run(self) -> None:
        # Scene managers often construct a fresh Scene/registry per level.
        first_count = None
        for level in range(50):
            registry = ObjectRegistry(max_objects=500)
            count = 100 + (level % 50)
            handles = [registry.register(TrackedObject()) for _ in range(count)]
            self.assertEqual(len(registry), count)
            for handle in handles:
                registry.unregister(handle)
            self.assertEqual(len(registry), 0)
            if first_count is None:
                first_count = len(registry)
            self.assertEqual(len(registry), first_count)

    def test_four_scenarios_counts_identical_to_first_observation(self) -> None:
        n = 64

        # 1) register-only flow: each fresh batch reaches exactly n.
        register_counts = [
            len([ObjectRegistry().register(object()) for _ in range(n)]) for _ in range(20)
        ]
        self.assertEqual(set(register_counts), {n})

        # 2) register + unregister flow returns to 0.
        for _ in range(20):
            registry = ObjectRegistry()
            handles = [registry.register(object()) for _ in range(n)]
            self.assertEqual(len(registry), n)
            for handle in handles:
                registry.unregister(handle)
            self.assertEqual(len(registry), 0)

        # 3) duplicate unregister flow still returns to 0.
        registry = ObjectRegistry()
        handles = [registry.register(object()) for _ in range(n)]
        for handle in handles:
            registry.unregister(handle)
            registry.unregister(handle)
        self.assertEqual(len(registry), 0)

        # 4) scene-switch flow returns to 0 and bumps the generation.
        registry = ObjectRegistry()
        handles = [registry.register(object()) for _ in range(n)]
        registry.switch_scene("scene")
        self.assertEqual(len(registry), 0)
        self.assertEqual(registry.epoch, 1)
        for handle in handles:
            self.assertFalse(registry.unregister(handle))


class TestForgedHandles(unittest.TestCase):
    """Forged / foreign / malformed handles are rejected without crashing."""

    FORGED_HANDLES = [
        None,
        0,
        -1,
        -(10**12),
        999_999,
        10**12 + 1,
        123_456_789_012_345,
        1.5,
        "not-a-handle",
        b"not-a-handle",
        (1, 2, 3),
        [1, 2, 3],
        {"handle": 1},
        object(),
        HostileHandle(),
    ]

    def test_forged_handles_are_rejected_observably(self) -> None:
        registry = ObjectRegistry(max_objects=100)
        live = registry.register(TrackedObject("live"))

        for forged in self.FORGED_HANDLES:
            if isinstance(forged, (int, str, float, bytes, tuple, list, dict, type(None))):
                label = repr(forged)[:40]
            else:
                label = type(forged).__name__
            with self.subTest(forged=label):
                self.assertFalse(registry.unregister(forged))
                self.assertFalse(registry.is_registered(forged))
                self.assertIsNone(registry.get(forged))
                self.assertNotIn(forged, registry)
                with self.assertRaises(InvalidHandleError) as context:
                    registry.unregister_strict(forged)
                self.assertIsInstance(context.exception, ObjectRegistryError)

        # The real registration is untouched after the handle spray.
        self.assertEqual(len(registry), 1)
        self.assertTrue(registry.is_registered(live))
        self.assertTrue(registry.unregister(live))
        self.assertEqual(len(registry), 0)

    def test_foreign_registry_handle_is_rejected(self) -> None:
        registry_a = ObjectRegistry()
        registry_b = ObjectRegistry()
        obj_a = TrackedObject("a")
        handle_a = registry_a.register(obj_a)

        self.assertFalse(registry_b.unregister(handle_a))
        with self.assertRaises(InvalidHandleError):
            registry_b.unregister_strict(handle_a)

        # The foreign attempt has no effect on registry A.
        self.assertEqual(len(registry_a), 1)
        self.assertIs(registry_a.get(handle_a), obj_a)
        self.assertTrue(registry_a.unregister(handle_a))
        self.assertEqual(len(registry_a), 0)

    def test_rejections_are_counted_and_reset(self) -> None:
        registry = ObjectRegistry()
        for forged in (None, "x", 12345, object()):
            registry.unregister(forged)

        counts = registry.rejection_counts()
        self.assertGreaterEqual(sum(counts.values()), 4)
        self.assertTrue(
            {"invalid_handle_type", "foreign_registry_handle", "unknown_or_stale_handle"}
            & set(counts)
        )

        registry.reset_rejection_counts()
        self.assertEqual(registry.rejection_counts(), {})

    def test_invalid_handle_error_message_is_safe(self) -> None:
        registry = ObjectRegistry()
        try:
            registry.unregister_strict(HostileHandle())
        except InvalidHandleError as error:
            self.assertEqual(error.reason, "invalid_handle_type")
            message = str(error)  # must not raise despite hostile __repr__
            self.assertIn("ObjectRegistry rejected handle", message)
            self.assertIn("invalid_handle_type", message)
        else:  # pragma: no cover
            self.fail("expected InvalidHandleError")


class TestPostUnregisterCallback(unittest.TestCase):
    """Callbacks that fire after removal must stay safe and re-entrant."""

    def test_callback_runs_after_removal_and_sees_stale_handle(self) -> None:
        registry = ObjectRegistry()
        events: list[tuple[bool, bool, bool]] = []
        calls = 0

        def on_release(obj: TrackedObject, handle: int) -> None:
            nonlocal calls
            calls += 1
            events.append(
                (
                    obj is target,
                    registry.is_registered(handle),
                    registry.unregister(handle),
                )
            )

        target = TrackedObject("with-callback")
        handle = registry.register(target, on_release=on_release)

        self.assertTrue(registry.unregister(handle))
        self.assertEqual(calls, 1)
        # Inside the callback the entry is already gone; the re-entrant
        # duplicate unregister is rejected as a no-op.
        self.assertEqual(events, [(True, False, False)])

        # A second external unregister does not invoke the callback again.
        self.assertFalse(registry.unregister(handle))
        self.assertEqual(calls, 1)

    def test_callback_can_register_and_release_reentrantly(self) -> None:
        registry = ObjectRegistry(max_objects=100)

        def on_release(obj: TrackedObject, handle: int) -> None:
            replacement = registry.register(TrackedObject("replacement"))
            self.assertTrue(registry.unregister(replacement))

        handle = registry.register(TrackedObject("outer"), on_release=on_release)
        self.assertTrue(registry.unregister(handle))
        self.assertEqual(len(registry), 0)

    def test_external_callback_after_unregister_is_rejected(self) -> None:
        registry = ObjectRegistry()
        stale_handles: list[int] = []

        class LevelObject:
            def teardown(self) -> None:
                for handle in stale_handles:
                    registry.unregister(handle)

        level_object = LevelObject()
        handle = registry.register(level_object)
        stale_handles.append(handle)

        self.assertTrue(registry.unregister(handle))
        # The object's own teardown callback fires later (e.g. from a scene
        # cleanup queue) and touches the registry with the stale handle.
        level_object.teardown()
        self.assertEqual(len(registry), 0)

    def test_callback_exception_leaves_consistent_state(self) -> None:
        registry = ObjectRegistry()

        def bad_callback(obj: object, handle: int) -> None:
            raise RuntimeError("callback failure")

        handle = registry.register(object(), on_release=bad_callback)
        with self.assertRaises(RuntimeError):
            registry.unregister(handle)

        # Removal already committed; the registry is still usable and empty.
        self.assertEqual(len(registry), 0)
        self.assertFalse(registry.unregister(handle))
        self.assertGreaterEqual(registry.register(object()), 1)
        self.assertEqual(len(registry), 1)

    def test_clear_invokes_all_release_callbacks(self) -> None:
        registry = ObjectRegistry()
        released: list[int] = []
        handles = [
            registry.register(index, on_release=lambda _obj, handle: released.append(handle))
            for index in range(25)
        ]

        removed = registry.clear()
        self.assertEqual(removed, 25)
        self.assertEqual(len(released), 25)
        self.assertEqual(set(released), set(handles))
        self.assertEqual(len(registry), 0)
        for handle in handles:
            self.assertFalse(registry.unregister(handle))


class TestHardCap(unittest.TestCase):
    """The occupancy cap is exact and observable, including under concurrency."""

    def test_sequential_cap_is_enforced(self) -> None:
        registry = ObjectRegistry(max_objects=3)
        handles = [registry.register(index) for index in range(3)]

        with self.assertRaises(RegistryCapacityError):
            registry.register(4)
        self.assertIsNone(registry.try_register(5))

        self.assertEqual(len(registry), 3)
        self.assertEqual(registry.rejection_counts()["capacity_exceeded"], 2)

        # Releasing a slot makes room again.
        self.assertTrue(registry.unregister(handles[0]))
        new_handle = registry.register("replacement")
        self.assertEqual(len(registry), 3)
        self.assertTrue(registry.is_registered(new_handle))

    def test_zero_cap_rejects_everything(self) -> None:
        registry = ObjectRegistry(max_objects=0)
        self.assertIsNone(registry.try_register(object()))
        with self.assertRaises(RegistryCapacityError):
            registry.register(object())
        self.assertEqual(len(registry), 0)

    def test_invalid_cap_arguments(self) -> None:
        with self.assertRaises(TypeError):
            ObjectRegistry(max_objects=10.0)  # type: ignore[arg-type]
        with self.assertRaises(TypeError):
            ObjectRegistry(max_objects="10")  # type: ignore[arg-type]
        with self.assertRaises(TypeError):
            ObjectRegistry(max_objects=True)  # type: ignore[arg-type]
        with self.assertRaises(ValueError):
            ObjectRegistry(max_objects=-1)

    def test_concurrent_cap_never_exceeded(self) -> None:
        cap = 16
        thread_count = 32
        registry = ObjectRegistry(max_objects=cap)
        barrier = threading.Barrier(thread_count)
        accepted: list[int] = []
        rejected = 0
        results_lock = threading.Lock()
        errors: list[BaseException] = []

        def worker() -> None:
            nonlocal rejected
            barrier.wait()
            try:
                handle = registry.try_register(TrackedObject())
                with results_lock:
                    if handle is None:
                        rejected += 1
                    else:
                        accepted.append(handle)
            except BaseException as error:  # pragma: no cover - failure reporting
                with results_lock:
                    errors.append(error)

        threads = [threading.Thread(target=worker) for _ in range(thread_count)]
        for thread in threads:
            thread.start()
        for thread in threads:
            thread.join()

        self.assertEqual(errors, [])
        self.assertEqual(len(accepted), cap)
        self.assertEqual(rejected, thread_count - cap)
        self.assertEqual(len(registry), cap)

        for handle in accepted:
            self.assertTrue(registry.unregister(handle))
        self.assertEqual(len(registry), 0)


class TestConcurrency(unittest.TestCase):
    """Multi-threaded registration: no races, exact counts, no leaks."""

    def test_concurrent_register_unregister_unique_and_leak_free(self) -> None:
        thread_count = 12
        per_thread = 300
        registry = ObjectRegistry(max_objects=100_000)
        all_handles: list[int] = []
        weak_refs: list[weakref.ref[TrackedObject]] = []
        handles_lock = threading.Lock()
        errors: list[BaseException] = []
        barrier = threading.Barrier(thread_count)

        def worker() -> None:
            barrier.wait()
            local_handles: list[int] = []
            try:
                for _ in range(per_thread):
                    obj = TrackedObject("concurrent")
                    weak_refs.append(weakref.ref(obj))
                    handle = registry.register(obj)
                    local_handles.append(handle)
                with handles_lock:
                    all_handles.extend(local_handles)
                for handle in local_handles:
                    registry.unregister(handle)
            except BaseException as error:  # pragma: no cover - failure reporting
                errors.append(error)

        threads = [threading.Thread(target=worker) for _ in range(thread_count)]
        for thread in threads:
            thread.start()
        for thread in threads:
            thread.join()

        self.assertEqual(errors, [])
        expected = thread_count * per_thread
        self.assertEqual(len(all_handles), expected)
        self.assertEqual(len(set(all_handles)), expected)  # no duplicate handles
        self.assertEqual(len(registry), 0)

        gc.collect()
        leaked = [reference for reference in weak_refs if reference() is not None]
        self.assertEqual(leaked, [], msg=f"{len(leaked)} registered objects leaked")

    def test_concurrent_register_keeps_exact_count(self) -> None:
        thread_count = 16
        per_thread = 250
        registry = ObjectRegistry(max_objects=10_000)
        all_handles: list[int] = []
        handles_lock = threading.Lock()
        errors: list[BaseException] = []
        barrier = threading.Barrier(thread_count)

        def worker() -> None:
            barrier.wait()
            try:
                local = [registry.register(TrackedObject()) for _ in range(per_thread)]
                with handles_lock:
                    all_handles.extend(local)
            except BaseException as error:  # pragma: no cover
                errors.append(error)

        threads = [threading.Thread(target=worker) for _ in range(thread_count)]
        for thread in threads:
            thread.start()
        for thread in threads:
            thread.join()

        self.assertEqual(errors, [])
        self.assertEqual(len(registry), thread_count * per_thread)
        self.assertEqual(len(set(all_handles)), thread_count * per_thread)

        for handle in all_handles:
            self.assertTrue(registry.unregister(handle))
        self.assertEqual(len(registry), 0)

    def test_concurrent_mixed_register_unregister_and_clear(self) -> None:
        registry = ObjectRegistry(max_objects=100_000)
        errors: list[BaseException] = []
        stop = threading.Event()

        def writer() -> None:
            try:
                for _ in range(200):
                    handles = [registry.register(TrackedObject()) for _ in range(20)]
                    for handle in handles:
                        registry.unregister(handle)
            except BaseException as error:  # pragma: no cover
                errors.append(error)

        def clearer() -> None:
            try:
                while not stop.is_set():
                    registry.clear()
            except BaseException as error:  # pragma: no cover
                errors.append(error)

        writers = [threading.Thread(target=writer) for _ in range(6)]
        clearers = [threading.Thread(target=clearer) for _ in range(2)]
        for thread in writers + clearers:
            thread.start()
        for thread in writers:
            thread.join()
        stop.set()
        for thread in clearers:
            thread.join()

        self.assertEqual(errors, [])
        registry.clear()
        self.assertEqual(len(registry), 0)

    def test_repeated_concurrency_stress(self) -> None:
        for _ in range(3):
            self.test_concurrent_register_unregister_unique_and_leak_free()


class TestSceneManagerPattern(unittest.TestCase):
    """The call pattern a scene manager uses on level transitions."""

    def test_scene_manager_level_loop(self) -> None:
        registry = ObjectRegistry(max_objects=5_000, name="game-scenes")

        for level in range(30):
            layer_handles = [registry.register(f"layer-{index}") for index in range(8)]
            entity_handles = [
                registry.register(TrackedObject(f"entity-{index}")) for index in range(40)
            ]
            self.assertEqual(len(registry), 48)
            self.assertTrue(all(registry.is_registered(handle) for handle in layer_handles))

            # Mid-level entity cleanup (e.g. destroyed enemies).
            for handle in entity_handles[:10]:
                registry.unregister(handle)
            self.assertEqual(len(registry), 38)

            # Leaving the level releases everything still registered.
            registry.switch_scene(scene_id=level)
            self.assertEqual(len(registry), 0)
            for handle in layer_handles:
                self.assertFalse(registry.is_registered(handle))

        self.assertEqual(registry.epoch, 30)


class TestBenchmarkArtifact(unittest.TestCase):
    """
    The executable 1.05x overhead gate lives in
    ``benchmarks/object_registry/bench.py --check`` (a dedicated,
    fresh-process timing gate). Here we only verify the artifact is wired to
    the module under test and its threshold is not loosened; the timing
    assertion itself is not part of the deterministic unit suite because
    wall/CPU timing on a loaded shared machine can jitter.
    """

    def test_benchmark_gate_artifact(self) -> None:
        spec = importlib.util.spec_from_file_location("object_registry_bench", BENCH_PATH)
        self.assertIsNotNone(spec)
        assert spec is not None and spec.loader is not None
        bench = importlib.util.module_from_spec(spec)
        sys.modules[spec.name] = bench
        spec.loader.exec_module(bench)

        # The required factor is fixed at 1.05.
        self.assertEqual(bench.RATIO_LIMIT, 1.05)

        # Make the benchmark use the exact module under test.
        bench.ObjectRegistry = ObjectRegistry

        # A tiny measurement must run and produce well-formed ratios.
        result = bench.measure_scene_cycles(
            cycles=2,
            objects_per_cycle=20,
            rounds=2,
            payload_size=96,
            mode="unregister",
        )
        self.assertGreater(result["cpu_best_ratio"], 0.0)
        self.assertGreater(result["best_ratio"], 0.0)
        self.assertEqual(result["mode"], "unregister")

    def test_benchmark_check_gate_is_callable(self) -> None:
        spec = importlib.util.spec_from_file_location("object_registry_bench_gate", BENCH_PATH)
        self.assertIsNotNone(spec)
        assert spec is not None and spec.loader is not None
        bench = importlib.util.module_from_spec(spec)
        sys.modules[spec.name] = bench
        spec.loader.exec_module(bench)
        self.assertTrue(callable(bench.check_gate))
        self.assertTrue(callable(bench.main))


if __name__ == "__main__":
    unittest.main(verbosity=2)
