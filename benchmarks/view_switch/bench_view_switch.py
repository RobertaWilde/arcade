"""
Benchmark for repeatedly switching between views (lobby <-> level).

Simulates a game where the player finishes a level, returns to the
lobby and enters the next level, over and over. Each view builds its
UI (a UIManager with widgets) and its sections every time it is
entered, like a real game would.

Run from the repository root:

    python -m benchmarks.view_switch.bench_view_switch [--switches 100]

For every switch it records:

* how long the ``window.show_view()`` calls themselves took
* the cost of dispatching events (a frame-rate proxy: leaked event
  handlers make every dispatch slower)
* the window's event handler stack size (must stay flat)
* resident memory (must not keep growing)

and prints the first/last values plus the ratio between them. With
leaks, the ratios grow roughly linearly with the number of switches;
the acceptance targets are a frame-rate (dispatch cost) ratio <= 1.05
and a switch-time ratio <= 1.1.
"""

import argparse
import gc
import time

import arcade
from arcade.gui import UIDummy, UIManager


def get_rss_bytes() -> int:
    """Resident set size of this process in bytes."""
    try:
        import resource

        return resource.getrusage(resource.RUSAGE_SELF).ru_maxrss * 1024
    except ImportError:  # Windows
        return 0


class LobbyView(arcade.View):
    """Builds its UI every time it is shown, like a game lobby."""

    def __init__(self):
        super().__init__()
        self.ui: UIManager | None = None

    def on_show_view(self):
        self.ui = UIManager()
        for _ in range(5):
            self.ui.add(UIDummy())
        self.ui.enable()


class LevelView(arcade.View):
    """A level view with a section manager and a fresh UI per entry."""

    def __init__(self):
        super().__init__()
        self.section_manager = arcade.SectionManager(self)
        self.section_manager.add_section(arcade.Section(0, 0, 400, 300))
        self.ui: UIManager | None = None

    def on_show_view(self):
        self.section_manager.enable()
        self.ui = UIManager()
        self.ui.add(UIDummy())
        self.ui.enable()


def handler_count(window) -> int:
    return sum(len(frame) for frame in window._event_stack)


def dispatch_cost(window, rounds: int = 1000) -> float:
    """Seconds to dispatch ``rounds`` update events (frame-rate proxy)."""
    start = time.perf_counter()
    for _ in range(rounds):
        window.dispatch_event("on_update", 1 / 60)
    return time.perf_counter() - start


def main() -> None:
    parser = argparse.ArgumentParser()
    parser.add_argument("--switches", type=int, default=100)
    args = parser.parse_args()

    print(f"arcade: {arcade.__file__} ({arcade.version.VERSION})")

    window = arcade.Window(800, 600, "view switch benchmark", visible=False)
    lobby = LobbyView()
    level = LevelView()

    switch_times: list[float] = []
    window.show_view(lobby)
    for _ in range(args.switches):
        start = time.perf_counter()
        window.show_view(level)
        window.show_view(lobby)
        switch_times.append(time.perf_counter() - start)

    handlers = handler_count(window)
    managers = len(window._view_scoped_managers)
    gc.collect()
    rss = get_rss_bytes()
    cost = dispatch_cost(window)

    first = switch_times[0]
    last = switch_times[-1]
    print(f"switches:            {args.switches}")
    print(f"switch time first:   {first * 1e6:10.1f} us")
    print(f"switch time last:    {last * 1e6:10.1f} us  (ratio {last / first:.3f}, target <= 1.1)")
    print(f"switch time median:  {sorted(switch_times)[len(switch_times) // 2] * 1e6:10.1f} us")
    print(f"event handlers:      {handlers}  (must stay flat across switches)")
    print(f"registered managers: {managers}  (only the visible view's)")
    print(f"dispatch 1000x:      {cost * 1e3:10.3f} ms  (frame-rate proxy)")
    if rss:
        print(f"max RSS:             {rss / 1024 / 1024:10.1f} MiB")

    window.close()


if __name__ == "__main__":
    main()
