# Python benchmarks

`run.py` compares file loading and queries across Vortex-RDF, pyoxigraph,
pycottas and rdflib. It writes `target/bench/python.json` for the
[Python dashboard](https://vortex-rdf.github.io/vortex-rdf/#py).
Run `scripts/refresh.sh --only python,render` with GNU coreutils to rebuild
it. CodSpeed uses `test_codspeed.py`.

```bash
python3 python/bench/run.py                 # full run, from the repository root
BENCH_DIM=32 python3 python/bench/run.py    # quick pilot
cd python && uv run pytest bench/test_codspeed.py --codspeed
```

Harness design (per-library virtualenvs, dataset parity with `js/bench/datasets.ts`, `unsupported` cells where a library lacks the operation, matched-row counts cross-checked and any disagreement recorded in `config.countWarnings`) is documented in `run.py`, `worker.py` and `adapters.py`; `suite.py` holds the orchestration this suite shares with the Java one (`java/bench/run.py`).

The knobs this suite shares with the JS and Rust ones (`BENCH_SIZE`, `BENCH_DIM`, `BENCH_GRAPHS_QUADS`, `BENCH_TIMEOUT_MS`, the dataset shape and the CodSpeed sizes) are in [the shared table](../../js/bench/README.md#shared-knobs), with the suites that read each. This suite's own:

| Var | Default | Meaning |
| --- | --- | --- |
| `BENCH_PYTHON` | 3.13 | Python version the per-library virtualenvs are provisioned with |
| `PY_BENCH_QUERY_ITERS` / `PY_BENCH_QUERY_WARMUP` | 10 / 5 | measured / warmup iterations per query |
| `PY_BENCH_HEAVY_ITERS` / `PY_BENCH_FULL_SCAN_ITERS` | 3 / 3 | iterations for the heavy and full-scan phases |

## Memory runs

Each adapter's memory role runs in a fresh process of its own, `BENCH_MEMORY_RUNS` times (default 3; the shared section in [the JS README](../../js/bench/README.md#memory-runs) describes the panels). A run opens the store and disposes it before any read, then opens it again and reads every probe pattern once, and reports:

- **Store:** the live bytes right after the store is obtained minus those after its dispose, on a store no read has touched, so it leaves out the caches reads fill. The reads then run on a second store, obtained the same way;
- **two peaks:** `RssAnon` and `RssFile`, the sample with the highest sum out of a 2 ms `/proc/self/status` sampler during the reads, minus a baseline taken before the first open. The reads run on the second store, so a peak can include memory the allocator kept from the first.

Only the memory worker runs with `PYTHONMALLOC=malloc`. It uses glibc's
`mallinfo2` (`uordblks + hblkhd`) to count native and Python allocations,
including glibc's overhead for rdflib objects. The bindings' glibc tuning
stays enabled. For pycottas, the worker also counts the increase in
`duckdb_memory()` during open. DuckDB uses a separate allocator and its
connection can retain caches after the store closes.

Before opening a store the worker checks that the counter sees an 8 MiB
allocation. If the check fails or `mallinfo2` is unavailable, the worker
reports the error on stderr and exits non-zero. The suite continues with
the next adapter.

The store has no `close()`, so the dispose drops the reference and collects. The Vortex read goes through `iter_quads`, a chunk at a time; pycottas's `search()` collects its whole result, so its read peak includes that list.
