"""
Thread-safe, bounded registration table for scene objects.

This module provides :class:`ObjectRegistry`, a small component meant to be
called directly by scene management code (for example
:class:`arcade.scene.Scene`). It replaces the ad-hoc ``dict``/``list``
bookkeeping that tends to keep destroyed level objects alive across repeated
level enter/exit cycles.

Contract
--------
* Every registration returns an opaque integer *handle* (a monotonic token).
  A forged value, a malformed handle or a stale handle from a previous scene
  generation does not touch live state: tolerant calls return ``False`` and
  strict calls raise :class:`InvalidHandleError`.
* :meth:`ObjectRegistry.unregister` is idempotent and tolerant: it returns
  ``True`` when a live registration was removed and ``False`` for a duplicate,
  stale, unknown or malformed handle. It never raises for a bad handle.
  :meth:`ObjectRegistry.unregister_strict` raises
  :class:`InvalidHandleError` when a hard failure is preferred.
* The number of live registrations can never exceed ``max_objects``. The
  capacity check, handle allocation and insertion happen in one short locked
  critical section on the register path, so the cap and handle uniqueness
  hold under concurrent registration. Overflow is observable via
  :class:`RegistryCapacityError` from :meth:`ObjectRegistry.register`,
  ``None`` from :meth:`ObjectRegistry.try_register`, and the
  ``capacity_exceeded`` rejection counter.
* Unregistration claims the entry with an atomic ``dict.pop`` without taking
  the register lock, so concurrent release never blocks registration. Release
  callbacks run *after* the entry has been removed; re-entrant
  registration/unregistration from a callback is safe, and a callback that
  invokes the registry with a stale handle is rejected normally.
* Concurrent stress tests in ``tests/unit/test_object_registry.py`` verify
  unique handles, exact counts, cap enforcement and absence of leaks.

Example::

    registry = ObjectRegistry(max_objects=10_000)
    handle = registry.register(my_scene_object, on_release=my_scene_object.teardown)
    ...
    registry.unregister(handle)   # -> True; second call -> False
    registry.switch_scene()       # drop every object of the outgoing level
"""

from __future__ import annotations

import itertools
import threading
from collections.abc import Callable, Iterator
from typing import Any, Generic, TypeVar

__all__ = [
    "DEFAULT_MAX_OBJECTS",
    "ObjectRegistry",
    "SceneObjectRegistry",
    "ObjectRegistryError",
    "InvalidHandleError",
    "RegistryCapacityError",
]

_T = TypeVar("_T")

#: Default hard cap for a registry. Scene layers and major scene objects are
#: far fewer than this; code that registers per-sprite objects should pass an
#: explicit cap matching its level budget.
DEFAULT_MAX_OBJECTS = 100_000

# Rejection reason labels used by :meth:`ObjectRegistry.rejection_counts`.
REJECT_INVALID_TYPE = "invalid_handle_type"
REJECT_UNKNOWN = "unknown_or_stale_handle"
REJECT_CAPACITY = "capacity_exceeded"

_MISSING = object()
_NAME_SERIALS = itertools.count(1)


def _safe_repr(value: Any) -> str:
    """Return a short repr of an untrusted handle without letting ``__repr__`` raise."""
    try:
        return repr(value)[:120]
    except Exception:  # pragma: no cover - defensive against hostile objects
        return f"<unrepresentable {type(value).__name__}>"


class ObjectRegistryError(RuntimeError):
    """Base class for errors raised by :class:`ObjectRegistry`."""


class InvalidHandleError(ObjectRegistryError):
    """
    Raised by strict registry calls when a handle is malformed, unknown or
    already released.

    Args:
        handle: The rejected handle value.
        reason: One of the ``REJECT_*`` reason labels.
    """

    def __init__(self, handle: Any, reason: str) -> None:
        self.handle = handle
        self.reason = reason
        super().__init__(f"ObjectRegistry rejected handle {_safe_repr(handle)}: {reason}")


class RegistryCapacityError(ObjectRegistryError):
    """
    Raised when a registration would exceed the registry's hard ``max_objects`` cap.

    Args:
        max_objects: The configured hard cap.
    """

    def __init__(self, max_objects: int) -> None:
        self.max_objects = max_objects
        super().__init__(
            f"ObjectRegistry hard limit reached: at most {max_objects} registered object(s)."
        )


class ObjectRegistry(Generic[_T]):
    """
    A bounded, handle-based registration table for scene objects.

    The registry owns strong references to registered objects until they are
    unregistered or the registry is cleared. Handles are opaque positive ints
    and must be passed back to the registry that issued them.

    Args:
        max_objects: Hard upper bound on simultaneously registered objects.
            Must be a non-negative ``int`` (``bool`` is rejected). A value of
            ``0`` rejects every registration.
        name: Optional human-readable name used in ``repr`` and error messages.
    """

    __slots__ = (
        "_name",
        "_max_objects",
        "_entries",
        "_release_callbacks",
        "_sequences",
        "_register_lock",
        "_epoch",
        "_scene_id",
        "_stats_lock",
        "_rejection_counts",
    )

    def __init__(self, max_objects: int = DEFAULT_MAX_OBJECTS, *, name: str | None = None) -> None:
        if type(max_objects) is not int:
            raise TypeError(f"max_objects must be an int, got {type(max_objects).__name__!s}")
        if max_objects < 0:
            raise ValueError(f"max_objects must be non-negative, got {max_objects}")

        self._name = name or f"ObjectRegistry#{next(_NAME_SERIALS)}"
        self._max_objects = max_objects

        # handle -> registered object. dict pop is the atomic claim used by
        # unregister/clear, so a duplicate concurrent release removes nothing.
        self._entries: dict[int, _T] = {}
        # handle -> optional release callback, populated only when needed.
        self._release_callbacks: dict[int, Callable[[_T, int], None]] = {}
        # Monotonic per-registry handles; never reused, even after clear.
        self._sequences = itertools.count(1)
        # Guards the register critical section (cap check + id + insert).
        self._register_lock = threading.Lock()

        self._epoch = 0
        self._scene_id: str | int | None = None

        # Rejection counters are observability metadata and use their own lock
        # so the successful register/unregister hot path stays lock-light.
        self._stats_lock = threading.Lock()
        self._rejection_counts: dict[str, int] = {}

    @property
    def name(self) -> str:
        """The human-readable name of this registry."""
        return self._name

    @property
    def max_objects(self) -> int:
        """The configured hard capacity."""
        return self._max_objects

    @property
    def epoch(self) -> int:
        """Number of scene-generation resets (``clear``/``switch_scene``)."""
        return self._epoch

    @property
    def current_scene(self) -> str | int | None:
        """The scene id passed to the most recent :meth:`switch_scene`, if any."""
        return self._scene_id

    def __len__(self) -> int:
        """Return the number of currently registered objects."""
        return len(self._entries)

    def __contains__(self, handle: object) -> bool:
        """Return ``True`` if ``handle`` currently identifies a live registration."""
        return self.is_registered(handle)

    def __repr__(self) -> str:
        return (
            f"{type(self).__name__}(name={self._name!r}, "
            f"active={len(self._entries)}, max_objects={self._max_objects}, "
            f"epoch={self._epoch})"
        )

    def __enter__(self) -> ObjectRegistry[_T]:
        return self

    def __exit__(self, exc_type: object, exc: object, traceback: object) -> None:
        self.clear()

    def _record_rejection(self, reason: str) -> None:
        with self._stats_lock:
            self._rejection_counts[reason] = self._rejection_counts.get(reason, 0) + 1

    def rejection_counts(self) -> dict[str, int]:
        """
        Return a copy of the observable rejection counters.

        Keys are the ``REJECT_*`` reason labels; values count rejected calls
        since construction or the last :meth:`reset_rejection_counts`.
        """
        with self._stats_lock:
            return dict(self._rejection_counts)

    def reset_rejection_counts(self) -> None:
        """Reset all rejection counters to zero."""
        with self._stats_lock:
            self._rejection_counts.clear()

    def stats(self) -> dict[str, Any]:
        """Return a snapshot of occupancy and rejection state."""
        with self._stats_lock:
            rejections = dict(self._rejection_counts)
        return {
            "name": self._name,
            "active": len(self._entries),
            "max_objects": self._max_objects,
            "epoch": self._epoch,
            "scene_id": self._scene_id,
            "rejections": rejections,
        }

    def register(
        self,
        obj: _T,
        *,
        on_release: Callable[[_T, int], None] | None = None,
    ) -> int:
        """
        Register ``obj`` and return its opaque handle.

        The registry keeps a strong reference to ``obj`` until the handle is
        unregistered or the registry is cleared.

        Args:
            obj: The scene object to register. Any Python object is accepted.
            on_release: Optional callback invoked as ``on_release(obj, handle)``
                after the registration has been removed by
                :meth:`unregister`, :meth:`clear` or :meth:`switch_scene`.

        Returns:
            A positive integer handle owned by this registry instance.

        Raises:
            RegistryCapacityError: If ``max_objects`` live registrations already
                exist. Occupancy never exceeds the configured cap.
        """
        with self._register_lock:
            if len(self._entries) >= self._max_objects:
                self._record_rejection(REJECT_CAPACITY)
                raise RegistryCapacityError(self._max_objects) from None

            handle = next(self._sequences)
            self._entries[handle] = obj
            if on_release is not None:
                # Publish the callback together with the entry inside the
                # register critical section.
                self._release_callbacks[handle] = on_release
        return handle

    def try_register(
        self,
        obj: _T,
        *,
        on_release: Callable[[_T, int], None] | None = None,
    ) -> int | None:
        """Register like :meth:`register`, returning ``None`` when at capacity."""
        try:
            return self.register(obj, on_release=on_release)
        except RegistryCapacityError:
            return None

    def is_registered(self, handle: object) -> bool:
        """Return ``True`` if ``handle`` is a live registration of this registry."""
        return type(handle) is int and handle in self._entries

    def get(self, handle: object, default: _T | None = None) -> _T | None:
        """
        Return the object for a live ``handle`` or ``default`` otherwise.

        Malformed and stale handles yield ``default`` and are counted as
        rejections.
        """
        if type(handle) is not int:
            self._record_rejection(REJECT_INVALID_TYPE)
            return default
        obj = self._entries.get(handle, _MISSING)
        if obj is _MISSING:
            self._record_rejection(REJECT_UNKNOWN)
            return default
        return obj

    def get_strict(self, handle: object) -> _T:
        """
        Return the object for a live ``handle``.

        Raises:
            InvalidHandleError: If the handle is malformed, unknown or stale.
        """
        if type(handle) is not int:
            self._record_rejection(REJECT_INVALID_TYPE)
            raise InvalidHandleError(handle, REJECT_INVALID_TYPE)
        obj = self._entries.get(handle, _MISSING)
        if obj is _MISSING:
            self._record_rejection(REJECT_UNKNOWN)
            raise InvalidHandleError(handle, REJECT_UNKNOWN)
        return obj

    def unregister(self, handle: object) -> bool:
        """
        Remove the registration identified by ``handle``.

        Idempotent and never raises for an invalid handle:

        * Returns ``True`` when this call removed a live registration.
        * Returns ``False`` for a duplicate unregister, a stale handle from a
          previous scene, a forged/unknown value or a malformed handle. The
          rejection is counted in :meth:`rejection_counts`.

        The optional release callback runs after the entry is removed, so
        re-entrant calls observe the registration as gone.

        Returns:
            Whether a live registration was removed by this call.
        """
        if type(handle) is not int:
            self._record_rejection(REJECT_INVALID_TYPE)
            return False

        obj = self._entries.pop(handle, _MISSING)
        if obj is _MISSING:
            self._record_rejection(REJECT_UNKNOWN)
            return False

        callback = self._release_callbacks.pop(handle, None) if self._release_callbacks else None
        if callback is not None:
            callback(obj, handle)
        return True

    #: Common alias for :meth:`unregister`.
    deregister = unregister

    #: Common alias for :meth:`unregister`.
    remove = unregister

    def unregister_strict(self, handle: object) -> _T:
        """
        Remove and return the registered object for ``handle``.

        Raises:
            InvalidHandleError: If ``handle`` does not identify a live
                registration (including duplicate unregister and forged handles).
        """
        if type(handle) is not int:
            self._record_rejection(REJECT_INVALID_TYPE)
            raise InvalidHandleError(handle, REJECT_INVALID_TYPE)

        obj = self._entries.pop(handle, _MISSING)
        if obj is _MISSING:
            self._record_rejection(REJECT_UNKNOWN)
            raise InvalidHandleError(handle, REJECT_UNKNOWN)

        callback = self._release_callbacks.pop(handle, None) if self._release_callbacks else None
        if callback is not None:
            callback(obj, handle)
        return obj

    def clear(self) -> int:
        """
        Remove every registration (for example when leaving a level).

        All outstanding handles become stale and subsequent use is rejected.
        Release callbacks run after their entries are removed. Returns the
        number of registrations removed by this call.
        """
        with self._register_lock:
            removed = len(self._entries)
            if self._release_callbacks:
                # Snapshot so callbacks run after the table is emptied.
                items = list(self._entries.items())
                callbacks = self._release_callbacks
                self._entries.clear()
                # Replace rather than clear: ``callbacks`` keeps the old map
                # for invocation below, and future registrations use a fresh one.
                self._release_callbacks = {}
            else:
                items = []
                callbacks = None
                self._entries.clear()
        self._epoch += 1

        if callbacks is not None:
            for handle, obj in items:
                callback = callbacks.pop(handle, None)
                if callback is not None:
                    callback(obj, handle)
        return removed

    #: Alias for :meth:`clear`.
    reset = clear

    def switch_scene(self, scene_id: str | int | None = None) -> int:
        """
        Clear the outgoing scene's registrations and start a new generation.

        This is the entry point a scene manager calls on level transition.
        Handles from the previous scene are rejected as unknown/stale.

        Args:
            scene_id: Optional identifier of the incoming scene, stored in
                :attr:`current_scene` for diagnostics.

        Returns:
            The new epoch number after the reset.
        """
        self.clear()
        self._scene_id = scene_id
        return self._epoch

    def handles(self) -> Iterator[int]:
        """Yield the handles of all currently live registrations."""
        yield from tuple(self._entries)


#: Descriptive alias for callers that think in terms of scene objects.
SceneObjectRegistry = ObjectRegistry
