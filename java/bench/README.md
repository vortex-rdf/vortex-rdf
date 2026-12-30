# Java benchmarks

`run.py` compares file loading and queries across Vortex-RDF, hdt-java,
qEndpoint, Apache Jena and RDF4J. It writes `target/bench/java.json` for the
[Java dashboard](https://vortex-rdf.github.io/vortex-rdf/#java).
Run `scripts/refresh.sh --only java,render` to rebuild it.

```bash
scripts/refresh.sh --only java              # build what the suite needs, then the full run
python3 java/bench/run.py                   # the full run, once the builds below are done
BENCH_DIM=16 python3 java/bench/run.py      # quick pilot
mvn -f java/bench/pom.xml test -Dvortexrdf.library=$PWD/target/release/libvortex_rdf_jni.so \
    -Dvortexrdf.cli=$PWD/target/release/vortex-rdf-cli   # every adapter against the committed fixture
```

Requirements:
- JDK 25 or newer, with `javac`. RDF4J 6 needs it, and the same JDK runs every worker.
- Linux with glibc: the Store figure reads glibc's allocator statistics.
- Maven.
- `scripts/refresh.sh` checks both before its first stage. A run of `run.py` alone needs three builds first:
  - `cargo build --release -p vortex-rdf-java`;
  - `cargo build --release -p vortex-rdf-cli`, a separate invocation, so the CLI's allocator feature stays out of the JNI library, whose native memory the Store figure reads through glibc;
  - `mvn -f java/bench/pom.xml package -DskipTests`.

Harness design:
- **The dataset and the orchestration are the Python suite's.** `run.py` writes its data through `python/bench/datasets.py` and runs through `python/bench/suite.py`, so this tab measures the Python tab's data by the same rules.
- **Isolation.** Each adapter runs in its own JVM, on its library's own classpath (`target/<module>.jar` and `target/lib/`): the counterpart of the Python suite's one virtualenv per library.
- **The worker.** `harness/.../Worker.java` holds the phases, including a JIT warm-up before any pattern is timed. It writes its result to a file, never to stdout, which some libraries log to.
- **Memory and size.**
  - Each query worker's peak memory comes from `wait4`, so the Vortex CLI that a build runs counts too. That peak still drives the dashboard's memory-pressure warning.
  - The memory runs measure the store alone, in `BENCH_MEMORY_RUNS` more JVMs per adapter (see [Memory runs](#memory-runs)). Store comes from `Footprint` right after the open and after the dispose, on a store of its own that no read has touched, on a thread of its own. The two peaks come from a 2 ms sampler during the reads, on a second open, above a baseline read before the first open. Each run first checks that both of `Footprint`'s counters see a block held.
  - Sizes on disk are allocated blocks.
- **The fixture and the adapters.** Every adapter must pass `AdapterContract` on the committed 512-row fixture, which `run.py --fixture` regenerates. Each library's setup is in its module's adapter.

The knobs this suite shares with the others (`BENCH_SIZE`, `BENCH_DIM`, `BENCH_GRAPHS_QUADS`, `BENCH_TIMEOUT_MS` and the dataset shape) are in [the shared table](../../js/bench/README.md#shared-knobs). This suite's own:

| Var | Default | Meaning |
| --- | --- | --- |
| `JAVA_BENCH_QUERY_ITERS` / `JAVA_BENCH_QUERY_WARMUP` | 10 / 5 | measured / warmup iterations per query |
| `JAVA_BENCH_HEAVY_ITERS` / `JAVA_BENCH_FULL_SCAN_ITERS` | 3 / 3 | iterations for the heavy and full-scan phases |
| `JAVA_BENCH_JIT_WARMUP_MS` | 2000 | the JIT warm-up budget, split evenly between the patterns: each runs, discarded, for its share before any is timed |
| `JAVA_BENCH_XMX` | 6g | every worker JVM's `-Xmx` |

## Memory runs

Each adapter's memory role runs in a JVM of its own, `BENCH_MEMORY_RUNS` times (default 3; the shared section in [the JS README](../../js/bench/README.md#memory-runs) describes the panels), after its query worker. A run opens the store the query worker built and disposes it before any read, then opens it again, reads every probe pattern once and disposes it, and reports:

- **Store:** the live bytes right after the store is obtained minus those after its dispose, on a store no read has touched, so it leaves out the caches reads fill. The reads then run on a second store, obtained the same way. Each reading follows a full collection (`Footprint`): the Java heap in use, plus glibc's `mallinfo2` (`uordblks + hblkhd`) less the JVM's own allocations, which its native memory tracking (`-XX:NativeMemoryTracking=summary`) reports;
- **two peaks:** `RssAnon` and `RssFile`, the sample with the highest sum out of a 2 ms `/proc/self/status` sampler during the reads, minus a baseline taken before the first open. The reads run on the second store, so a peak can include memory the allocator kept from the first.

Each store runs on a separate thread that exits when the store closes.
This releases data retained in thread-local variables.

Before opening a store, the worker allocates 8 MiB each on the Java heap
and in native memory. The heap counter must rise by 8 MiB and the native
counter by at least 7 MiB to allow for other JVM threads. On failure, the
worker reports the error on stderr and exits non-zero. The suite skips the
remaining runs for that adapter and continues with the next.

The worker maps Vortex file stores, hdt-java and qEndpoint. It loads
Vortex in-memory stores, builds Jena TIM and RDF4J MemoryStore from
triples, and opens Jena TDB2 and RDF4J LMDB stores. Vortex uses
`iterateQuads` with up to 8,192 rows per chunk. Mapped pages include
native code such as the JNI library, not just store data.

The peaks follow G1's heap sizing and the JIT's compilations as well as the store, so Store is the figure to compare between libraries.
