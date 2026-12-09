"""
Regression tests for resource cleanup when switching views.

Covers the reported issue of a game getting slower every time the
player goes back and forth between views (for example lobby -> level
-> lobby): each switch used to leave event handlers, UI managers and
section managers behind on the window, so event dispatch got slower,
memory grew, and stale UI elements kept reacting to input.
"""

import gc
import time
import weakref

import arcade
from arcade.gui import UIDummy, UIManager

SWITCH_COUNT = 100
WIDGETS_PER_VIEW = 3


class LobbyView(arcade.View):
    """A view which builds its UI every time it is entered.

    It deliberately does not disable its UIManager on hide, like the
    game in the original report. The window has to clean up after it.
    """

    def __init__(self):
        super().__init__()
        self.ui: UIManager | None = None
        self.enter_count = 0

    def on_show_view(self):
        self.enter_count += 1
        self.ui = UIManager()
        for _ in range(WIDGETS_PER_VIEW):
            self.ui.add(UIDummy())
        self.ui.enable()


class LevelView(arcade.View):
    """A view with a section manager which is never disabled by hand."""

    def __init__(self):
        super().__init__()
        self.section_manager = arcade.SectionManager(self)
        self.section_manager.add_section(arcade.Section(0, 0, 100, 100))
        self.enter_count = 0

    def on_show_view(self):
        self.enter_count += 1
        self.section_manager.enable()


def _handler_stack_size(window) -> int:
    return sum(len(frame) for frame in window._event_stack)


def test_repeated_view_switching_leaves_no_residual_handlers(window):
    lobby = LobbyView()
    level = LevelView()

    window.show_view(lobby)
    baseline = _handler_stack_size(window)

    for _ in range(SWITCH_COUNT):
        window.show_view(level)
        window.show_view(lobby)
        assert _handler_stack_size(window) == baseline

    window.hide_view()


def test_view_switching_disables_leftover_managers(window):
    lobby = LobbyView()
    level = LevelView()

    window.show_view(lobby)
    first_ui = lobby.ui
    first_sections = level.section_manager

    window.show_view(level)
    # the lobby's UI manager was left enabled by the view, the window
    # must have disabled it when the lobby was hidden
    assert first_ui is not None
    assert not first_ui._enabled

    window.show_view(lobby)
    # same for the level's section manager
    assert not first_sections._enabled
    # ... and only the freshly created UI of the lobby is enabled
    assert lobby.ui is not first_ui
    assert lobby.ui._enabled

    window.hide_view()
    # hiding the last view cleans up as well
    assert not lobby.ui._enabled
    assert not first_sections._enabled


def test_view_switching_does_not_duplicate_ui(window):
    lobby = LobbyView()
    level = LevelView()

    window.show_view(lobby)
    for _ in range(SWITCH_COUNT):
        window.show_view(level)
        window.show_view(lobby)

    # the scene content of each entry matches the first entry
    assert lobby.enter_count == SWITCH_COUNT + 1
    assert lobby.ui is not None
    assert len(lobby.ui.children[UIManager.DEFAULT_LAYER]) == WIDGETS_PER_VIEW

    # exactly one UI manager is enabled, not one per entry
    enabled = [m for m in window._view_scoped_managers if m._enabled]
    assert enabled == [lobby.ui]

    window.hide_view()


def test_view_switching_releases_old_views(window):
    refs = []

    for _ in range(10):
        lobby = LobbyView()
        level = LevelView()
        refs.extend(
            [
                weakref.ref(lobby),
                weakref.ref(level),
                weakref.ref(level.section_manager),
            ]
        )
        window.show_view(lobby)
        window.show_view(level)
        window.show_view(lobby)
        refs.append(weakref.ref(lobby.ui))

    del lobby, level
    window.hide_view()
    gc.collect()

    assert [ref for ref in refs if ref() is not None] == []


def test_view_switching_keeps_object_counts_stable(window):
    def live_counts():
        gc.collect()
        managers = sum(isinstance(o, UIManager) for o in gc.get_objects())
        views = sum(isinstance(o, (LobbyView, LevelView)) for o in gc.get_objects())
        return managers, views

    window.show_view(LobbyView())
    gc.collect()
    managers_before, views_before = live_counts()

    for _ in range(SWITCH_COUNT):
        window.show_view(LevelView())
        window.show_view(LobbyView())

    managers_after, views_after = live_counts()
    window.hide_view()

    # at most the currently shown view and its UI manager may still be alive
    assert managers_after - managers_before <= 1
    assert views_after - views_before <= 1


def test_event_dispatch_cost_stays_flat(window):
    """Dispatching an event must not get slower with every switch."""
    lobby = LobbyView()
    level = LevelView()

    def dispatch_cost(rounds=2000):
        start = time.perf_counter()
        for _ in range(rounds):
            window.dispatch_event("on_update", 1 / 60)
        return time.perf_counter() - start

    window.show_view(lobby)
    window.show_view(level)
    cost_first = dispatch_cost()

    for _ in range(SWITCH_COUNT):
        window.show_view(lobby)
        window.show_view(level)

    cost_last = dispatch_cost()
    window.hide_view()

    # generous bound against timer noise; a leak makes this grow ~100x
    assert cost_last < cost_first * 3 + 0.01
