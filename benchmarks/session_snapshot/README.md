# Session snapshot benchmark

Measures the session snapshot performance gate: a 100 MiB game state must be
snapshotted in under 200 ms end-to-end (serialization + CRC marker + atomic
file write + table update).

Run from the repository root:

```bash
python -m benchmarks.session_snapshot.bench
python -m benchmarks.session_snapshot.bench <commit> --runs 7
```

The optional commit argument exists for compatibility with
`benchmarks/bench.sh` (hyperfine compares commits); it is ignored locally.

The benchmark builds a realistic state dictionary containing a 100 MiB
`bytes` blob, takes one warmup snapshot per run, then times a measured
snapshot and the matching validated recovery. Each run uses an isolated
temporary directory that is removed afterwards. A run exits non-zero when the
worst measured snapshot reaches the 200 ms budget.

Reference numbers on a typical Linux container (16 cores, tmpfs `/tmp`):
median snapshot ~50 ms, worst ~75 ms; recovery (read + CRC + pickle decode)
~115-165 ms.
