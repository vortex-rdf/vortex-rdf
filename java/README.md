# Vortex-RDF for Java
[![Maven Central](https://img.shields.io/maven-central/v/io.github.vortex-rdf/vortex-rdf.svg)](https://central.sonatype.com/artifact/io.github.vortex-rdf/vortex-rdf)

Query [Vortex-RDF](../README.md) files from Java 17 or later.
The read-only `org.vortexrdf` API calls the Rust core through JNI.
Build the file with the CLI, Python or JavaScript, then open it with
`VortexRdfStore`. The default reader memory-maps the file.

## Install

Add `io.github.vortex-rdf:vortex-rdf` from Maven Central. With Maven:

```xml
<dependency>
  <groupId>io.github.vortex-rdf</groupId>
  <artifactId>vortex-rdf</artifactId>
  <version>0.16.0</version>
</dependency>
```

With Gradle:

```kotlin
implementation("io.github.vortex-rdf:vortex-rdf:0.16.0")
```

The published jar loads a bundled native library on Linux (x86_64 or arm64,
glibc 2.28 or later), macOS (Intel or Apple Silicon) and Windows (x64).
See [Build](#build) for library overrides and the Java 24+ native access flag.

## Build

To build the bindings from a checkout of this repository:

```bash
cargo build --release -p vortex-rdf-java        # target/release/libvortex_rdf_jni.so (.dylib on macOS, vortex_rdf_jni.dll on Windows)
cd java && mvn package -DskipTests              # target/vortex-rdf-X.Y.Z.jar, X.Y.Z the workspace version
```

The tests are skipped here because they read fixture stores built separately (see [Development](#development)).

The JVM looks for the native library in this order, skipping blank settings:

1. The `vortexrdf.library` system property.
2. The `VORTEX_RDF_JNI_LIB` environment variable.
3. The bundled library for this platform.
4. `vortex_rdf_jni` on `java.library.path`.

The local build above does not bundle the library. To specify its path:

```bash
java -Dvortexrdf.library=/path/to/libvortex_rdf_jni.so -cp vortex-rdf-X.Y.Z.jar:. MyApp
```

The bundled library runs from a private directory under `java.io.tmpdir`.
If that location is mounted `noexec`, set `-Djava.io.tmpdir` to a directory
that allows execution or specify `vortexrdf.library` directly. Normal JVM
shutdown removes the directory. On Windows, the next JVM removes the DLL.

On Java 24 and later, loading a native library is a restricted operation. Add `--enable-native-access=ALL-UNNAMED` on the class path, or `--enable-native-access=org.vortexrdf` (the jar's module name) on the module path, so the JVM does not print a warning.

## Quick start

```java
import java.nio.file.Paths;
import org.vortexrdf.VortexRdfStore;

try (VortexRdfStore store = VortexRdfStore.open(Paths.get("data.vortex"))) {   // memory-mapped, layout auto-detected
    store.size();                                                         // number of quads
    store.count(null, "<http://xmlns.com/foaf/0.1/name>", null, null);    // match count, no terms materialized
    for (String[] quad : store.quads(null, "<http://xmlns.com/foaf/0.1/name>", null, null)) {
        System.out.println(quad[0] + " " + quad[2]);                      // {s, p, o, g}
    }
}
```

## Reading quads

Patterns use `(subject, predicate, object, graph)` order. Pass `null` to
match any value or `""` to select the default graph. Use N-Triples strings
such as `<iri>`, `_:b0`, `"lit"@en` or `"3"^^<http://www.w3.org/2001/XMLSchema#integer>`.

```java
store.layout();                      // "dictionary" | "default" | "typed-object"
store.indexes();                     // e.g. [secondary-by-reference]
store.count(s, p, o, g);             // long
store.quads(s, p, o, g);             // List<String[]>, rows {s, p, o, g}
store.iterateQuads(s, p, o, g);      // QuadIterator: the same rows, read a chunk at a time; close it when done
```

All layouts return the same results. Each row is a separate `String[4]`
that you can modify. The native library transfers up to 65,536 rows per
chunk. Repeated terms in a chunk share a `String`.

Failures are unchecked and typed by their cause:

- `IllegalArgumentException`: invalid argument. For a malformed term, the
  message names the position. Strings with unpaired surrogates cannot occur
  in UTF-8 data: they match nothing and `encode` returns `ABSENT`.
- `UncheckedIOException`: file open or read failure. The cause is an `IOException`.
- `VortexException`: invalid store or unsupported operation, such as using
  term codes or a keep without a dictionary.

## Probes

A `Probe` combines a pattern with restrictions on the matching rows. Each
position can be unbound, a term or a [term code](#term-codes-low-level).
Probes are immutable, so you can share and reuse them.

```java
import org.vortexrdf.Probe;
import org.vortexrdf.Probe.Position;

Probe names = Probe.of(null, "<http://xmlns.com/foaf/0.1/name>", null, null);
store.count(names);                                     // the same reads take a probe
store.quads(names.offset(20).limit(10));                // rows 20 to 29 of the match, in its order
store.count(names.limit(1)) > 0;                        // whether any quad matches, reading at most one row
store.countMany(List.of(names, Probe.of(alice, null, null, null)));  // long[], counted together
```

- `offset(rows)` and `limit(rows)` cut the match after its keeps: the rows of one probe come in the same order on every call, so windows page through it.
- `keep(position, codes...)` keeps the rows whose code at that position is one of the codes, and `keepRange(position, start, end)` those whose code is from `start` to `end`, exclusive: a term kind (`TermDictionary.ranges()`) is one such range. Keeps need a store with a term dictionary. They run subject first, then predicate, object and graph, whatever order they were added in (two at one position in the order added), and one the store's bounds already settle runs not at all: a keep of codes no row can hold answers an empty match before any row is read.
- `countMany` counts several probes in one call, each as a task of its own on the library's threads, so a file store overlaps their reads. Every probe is checked before any is counted. At most a lookahead of them run at a time, twice the processors and at least 64 by default; `countMany(probes, lookahead, cancel)` sets a smaller one for heavy scan probes.

## View statistics

`viewStatistics` takes a probe as `count` does and answers what the store promises about its view before reading it, for a planner that orders joins or sizes its tables: a `ViewStatistics` of a `CountHint` of the view's rows and one per position, in `{s, p, o, g}` order, of the distinct terms its rows hold there, or `null` where the store knows nothing without reading.

```java
import org.vortexrdf.ViewStatistics;
import org.vortexrdf.ViewStatistics.CountHint;

ViewStatistics stats = store.viewStatistics(names);           // or viewStatistics(s, p, o, g)
CountHint rows = stats.rows();                                // rows.exact(): a Long, null where unknown; rows.upperBound()
CountHint[] distinct = stats.distinctCounts();                // {s, p, o, g}: subjects and objects; p and g are null
store.viewStatistics(names.limit(10)).rows().upperBound();    // at most 10
```

- The view is the one `count` counts, built as Rust chains `match_pattern`, `keep_many` and `window` (core's `probe_statistics`): its terms are looked up, and each keep runs or waits as Rust's `keep` decides. One that waits, such as a keep only a scan over the rows answers, leaves the rows before it as the bound of the count, as a filter still to test them does. A window runs waiting keeps and filters only as far as its last row, and counts the rows it keeps. Building the view is that chain's work, so a keep that runs, or a window over a keep or filter that waits, costs about what `count` does for the same probe.
- A probe that binds a predicate, on a Dictionary store with predicate counts (every one this version builds, and a file that carries them: [file format §3.2](../docs/file-format.md#32-the-predicate-counts)), holds the hints of its subjects and objects: exact while its row count is exact and is every quad with that predicate (a predicate a `secondary-by-copy` index serves as one run, say), otherwise bounds, the lesser of the predicate's counts and the view's row bound, so a probe binding the predicate alone has the predicate's own counts as its bounds even where `rows().exact()` is null. No other view and no other position has one ([interfaces §3](../docs/interfaces.md#3-what-a-view-promises-before-it-is-read)).
- `ViewStatistics` and `CountHint` are values: `distinctCounts()` answers a copy, and both compare by value. `viewStatistics(probe, cancel)` races a `CancelToken` as `count` does.

## Term codes (low-level)

A store of the `dictionary` layout keeps each term once in a dictionary sorted by type and then by value, and its columns hold integer **term codes**, each its term's rank there: codes compare as their terms' types and values do, not as their spellings. A query engine that holds codes (a join's per-binding lookup, say) can bind a probe's positions to codes and skip the term lookups altogether; a probe may mix terms and codes.

- A code is a non-negative `long`; a negative one, such as `VortexRdfStore.NONE` (`-1`), is a free position.
- `encode` answers `VortexRdfStore.ABSENT` for a term the store lacks: a code past every dictionary, which matches nothing, so it can go into a probe as it is.

A code or a keep raises `VortexException` on a store without a dictionary, which `store.dictionary()` tells in advance; so do `matchCodes` and `matchCodeChunks`, which hand out codes. A count of a pattern with every position free reads no code, and answers on every layout.

```java
TermDictionary dict = store.dictionary().orElseThrow();       // absent for other layouts
long name = dict.encode("<http://xmlns.com/foaf/0.1/name>");  // code of a term, or ABSENT
dict.decode(name);                                            // N-Triples spelling, or null past the dictionary
dict.decodeMany(codes);                                       // a whole column, its distinct terms once a chunk
dict.ranges().literals().contains(code);                      // a code's term kind: literals, IRIs or blank nodes

Probe byName = Probe.of(null, null, null, null).with(Position.PREDICATE, name);  // or Probe.ofCodes(NONE, name, NONE, NONE)
long n = store.count(byName);

ByteBuffer rows = ByteBuffer.allocateDirect(4096 * VortexRdfStore.ROW_BYTES).order(ByteOrder.nativeOrder());
int got = store.matchCodes(byName, rows, 4096);                // the first 4096 rows at most
for (int i = 0; i < got; i++) {
    long s = rows.getLong(i * VortexRdfStore.ROW_BYTES), o = rows.getLong(i * VortexRdfStore.ROW_BYTES + 16);
}

try (CodeChunks chunks = store.matchCodeChunks(byName)) {
    for (int k; (k = chunks.next(rows, 4096)) > 0; ) {         // the whole match, up to 4096 rows a call
        // rows 0 .. k-1 of the buffer, as above
    }
}
```

`matchCodes` fills a reusable, writable direct buffer with `(s, p, o, g)` codes, four longs per row, from its start: the probe's rows, at most as many as the call asks for.

- A match can be read in windows by the probe's offset. Every window of one probe comes in the same row order, but each call finds its window anew.
- `matchCodeChunks` reads a whole match into the same kind of buffer, the next rows each call, with no offset to keep, and reads each row once; close it, or drain it, when done. Read a long match this way rather than in windows.
- A pattern that cannot match gives no rows, not an error: `ABSENT`, a code past the dictionary, or a literal in the subject position.
- `countCodes(s, p, o, g)`, `matchCodes(s, p, o, g, offset, out, maxRows)` and `matchCodeChunks(s, p, o, g)` read the probe `Probe.ofCodes(s, p, o, g)`.

When a store can locate a probe's rows by binary search, a probe is one located run: a prefix of the quad table's `(s, p, o, g)` order, with `secondary-by-copy` one of the predicate- and object-led orders, or with `secondary-by-reference` a predicate's or an object's rows, which its reference index lists in the quad table's order, in a file or in memory. A probe binding codes alone needs no dictionary search; one binding terms needs one search per term, on a store whose rows are all in its dictionary (a term the dictionary lacks matches nothing). Its keeps narrow the run: a keep on a bound position by its code, one on the position the run is sorted by (the first after the bound ones) by binary search, a set of objects on a predicate's reference run (or of predicates on an object's) by reading those codes' own runs in their reference index, merged in the run's order, where that costs less than testing the rows the probe reads (64 rows of the run a code, and 2 a row the codes list), and any other by testing the run's rows. Any other probe takes the general match, which returns the same rows, and so does one with a keep the general match looks up for less than that test: a keep on the position the run is sorted by, or on the subject of a reference run, which it searches, over more than 64 rows of the run a code, or a set of subjects, which it locates, over more than 64 rows a subject; on a `secondary-by-copy` order, only while the general match looks them up rather than reading the whole run: up to 64 codes searched or subjects located, plus one per 128 rows of the run. A pattern with a bound slot past the located prefix (a bound graph after a free position) checks the run's rows against it, a zone at a time: the store's statistics settle most zones whole (none of their rows hold the graph, or all do), so a count reads only the zones holding the graph among other graphs, on their encoding, and a window reads only those zones' rows. A first window that the run's first 4,096 rows fill, such as a 64-row first page, is read from those rows without asking the statistics. Every `matchCodes` window still finds its place anew, while `matchCodeChunks` reads each row it checks once.

For measurements, four switches are read once when the native library loads: `VORTEX_RDF_LOCATE=0` makes every probe take the general match, `VORTEX_RDF_ZONES=0` makes a located run check every row instead of deciding zones from the store's statistics, and leaves the general match's zone pruning to the bounds, without the recorded graphs, `VORTEX_RDF_SPREAD=0` keeps every in-memory compare on its calling thread, where a wide one running alone would spread over the cores, and `VORTEX_RDF_COUNTERS=1` makes `VortexRdfStore.engineCounters()` count the encoded-search work (leaves searched encoded or decoded, probes, gathers, equality scans), a located run's zone decisions (`zone_column`, `zone_none`, `zone_all`, `zone_recorded`, `zone_counted`) and the rows it reads to check (`check_read`); all zero without it.

## Testing term conditions over codes

`TermDictionary.filterCodes` tests a SPARQL condition on terms, such as a `FILTER`'s regular expression, numeric bound, language or datatype, over candidate codes in one native call, so an engine need not decode each candidate to test it. `filterCodesAll` tests a conjunction, such as the two bounds of a range, reading each candidate once for all its members. The kinds, options, checks and answers are those of Python's `TermDict.filter_codes` and `filter_codes_all`.

```java
TermDictionary.CodeRange literals = dict.ranges().literals();
long[] candidates = LongStream.range(literals.start(), literals.end()).toArray();  // every literal, say
TermDictionary.Filtered names = dict.filterCodes(TermPredicate.of("regex", "^ali").flags("i"), candidates);
TermDictionary.Filtered range = dict.filterCodesAll(
        List.of(TermPredicate.of("num_gt", "5"), TermPredicate.of("num_lt", "10")), candidates);
Probe byName = Probe.of(null, "<http://xmlns.com/foaf/0.1/name>", null, null);
if (names.undecided().length == 0) {  // else the engine tests those codes' terms itself and keeps those that pass
    long n = store.count(byName.keep(Position.OBJECT, names.passed()));  // the rows whose name passes
}
```

- The candidates are sorted, unique codes inside the dictionary. The answer is two ascending subsets of them, `passed()` and `undecided()`; a candidate in neither fails.
- A verdict is made natively only where it is certain: a candidate an engine may read differently is undecided, for the engine to test itself. An engine keeps the passed codes, tests the undecided ones and drops the rest.
- `TermPredicate.of(kind, arg)` builds a predicate; `flags` sets `regex`'s flags, and `caseMap` and `asStr` the string kinds' options; `TermPredicate`'s documentation lists the kinds. An unknown kind, an argument the kind cannot read or an option it does not take raises `IllegalArgumentException` when a dictionary tests the predicate.

## Streaming a match

`quads` returns a whole match at once, read to the end. `iterateQuads` reads it a chunk at a time instead, so a long match never sits in memory whole and a caller that stops early reads no more of it:

```java
try (QuadIterator rows = store.iterateQuads(null, "<http://xmlns.com/foaf/0.1/name>", null, null)) {
    while (rows.hasNext()) {
        String[] quad = rows.next();                                     // {s, p, o, g}, a fresh array
    }
}

try (Stream<String[]> rows = store.iterateQuads(s, p, o, g, 4096).stream()) {  // 4,096 rows a chunk, 8,192 by default
    rows.limit(10).forEach(quad -> System.out.println(quad[2]));                // closing the stream closes the iterator
}
```

The probe is checked and matched when `iterateQuads` is called, so a malformed term raises there; the rows are read as the iterator is pulled, at most `batchRows` at a time: a smaller batch brings the first rows sooner, at the cost of more native calls over the whole match. `matchCodeChunks`, shown under [Term codes](#term-codes-low-level), does the same for the rows' codes: each `next(out, maxRows)` writes the next rows into the buffer as `matchCodes` writes them, and returns 0 once the match is spent.

Both read a match in the order `quads` and `matchCodes` return it: base row order, `(s, p, o, g)` (of the codes in a `dictionary` store, of the spellings in the others), except on a pattern a `secondary-by-copy` index serves, read in that index's order (a predicate's rows by object, then subject), but where a set of subjects kept of such a pattern is located in the base (a few subjects of a pattern that index sorts by object first), read in base order. The order is the same on every call of a probe, and its window applies to it.

## Cancelling reads

```java
import org.vortexrdf.CancelToken;

CancelToken cancel = new CancelToken();
long[] counts = store.countMany(probes, 64, cancel);       // every read a query makes can share one token
try (QuadIterator rows = store.iterateQuads(names, VortexRdfStore.DEFAULT_BATCH_ROWS, cancel)) {
    // ...
}
cancel.cancel();                                         // from any thread: the reads racing it stop
```

`count`, `countMany`, `matchCodes`, `iterateQuads`, `matchCodeChunks` and `viewStatistics` take a `CancelToken`, one token serving any number of reads, of any stores, on any threads. Once it is cancelled, a read waiting for data stops there (on file, at the next split boundary or block of 65,536 rows) and throws `java.util.concurrent.CancellationException`, a `countMany` dropping every probe in flight; an iterator throws so at its next chunk and then answers no more rows; and a read given the token later throws before it reads. A result already complete is returned. Without a token, or with `null`, a read is not raced, and it runs on the calling thread, except `countMany`'s probes, which always run as tasks of their own.

## Threads, memory and lifetime

A store is safe to query from any number of threads. `close()` waits for the calls in progress, and later calls raise `IllegalStateException`. A file store is memory-mapped: what stays in RAM is the operating system's page cache plus a few MiB of rebuilt dictionary windows, and the file must not be modified while open (replace it by renaming a new file over it). `VortexRdfStore.open(path, true)` loads the whole store instead. Besides its result, a read holds one chunk of terms in transit: at most 16 MiB of them, or one row when that row's terms are larger.

Use a separate `QuadIterator` or `CodeChunks` per thread. Each holds up to
`batchRows` rows. Drain it or use try-with-resources to release its native
stream. Closing the store releases all its streams. Reading an unfinished
iterator after that raises `IllegalStateException`.

On Linux, [glibc settings](../README.md#memory-on-linux-with-glibc)
affect the entire JVM, not just the store.

## Development

The Rust side (`src/engine.rs` and the modules beside it, the logic, and `src/lib.rs`, the JNI glue) is tested by `tests/engine.rs`, `tests/payload.rs` and `tests/streams.rs` against a scan of the quads it was built from, for every pattern shape, layout and index set, by terms and by codes. The JUnit suite checks the same through the real library; it reads stores and oracle files that the crate's `fixtures` example writes:

```bash
cargo build -p vortex-rdf-java
cargo run -p vortex-rdf-java --example fixtures -- java/target/fixtures
cd java && mvn test        # reads ../target/debug's library; -Dvortexrdf.library=<path> for another
```

`scripts/ci-check.sh java-tests` does both. It also copies the library to `target/natives/org/vortexrdf/native/<platform>/`, where the published jar carries its copy, and `BundledLibraryTest` loads it from there in a JVM of its own, with neither `vortexrdf.library` nor `VORTEX_RDF_JNI_LIB` set; a plain `mvn test` skips that test. The JNI functions live in `src/lib.rs`; their Java declarations are the package-private `Native` class.
