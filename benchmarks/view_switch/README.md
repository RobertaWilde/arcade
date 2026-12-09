# View switch benchmarks

Run from the repository root: `python -m benchmarks.view_switch.bench_view_switch`.

Simulates a game that switches between two views (lobby and level)
100 times, where each view rebuilds its UI and sections on every
entry. It reports the per-switch time of the first and last switch,
the window's event handler stack size, the number of live view-scoped
managers, an event-dispatch cost (frame-rate proxy) and memory usage.

Use it to verify that repeatedly entering and leaving views does not
degrade performance: the first and last switch should take about the
same time, the handler stack must stay flat, and memory must not keep
growing.
