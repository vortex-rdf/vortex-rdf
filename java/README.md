# Vortex-RDF for Java
[![Maven Central](https://img.shields.io/maven-central/v/io.github.vortex-rdf/vortex-rdf.svg)](https://central.sonatype.com/artifact/io.github.vortex-rdf/vortex-rdf)

Query [Vortex-RDF](../README.md) files from Java 17 or later, without loading the whole dataset into memory. These bindings only read stores: create the files with the [command line tool](../README.md#quick-start), [Python](../python/README.md) or [JavaScript](../js/README.md).

### Contents

- [Install](#install)
- [Quick start](#quick-start)
- [Reading quads](#reading-quads)
- [Probes](#probes)
- [Files, memory and threads](#files-memory-and-threads)
- [Term codes](#term-codes-low-level)
- [View statistics](#view-statistics)
- [Cancelling](#cancelling-reads)
- [Native library](#native-library)
- [Development](#development)

## Install

With Maven:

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

The jar includes the native library for these systems:

| System | Processor |
| --- | --- |
| Linux with glibc 2.28 or later | x86_64 or arm64 |
| macOS | Intel or Apple Silicon |
| Windows | x64 |

From Java 24 on, the JVM prints a warning when it loads a native library. To avoid it, start the JVM with `--enable-native-access=ALL-UNNAMED`, or with `--enable-native-access=org.vortexrdf` if the jar is on the module path.

## Quick start

Save this small dataset as `people.ttl`. All the examples on this page use it.

```turtle
@prefix ex:   <http://ex.org/> .
@prefix foaf: <http://xmlns.com/foaf/0.1/> .

ex:alice foaf:name "Alice" ; 
   foaf:age 42 ; 
   foaf:knows ex:bob .

ex:bob foaf:name "Bob" ;   
   foaf:age 25 .
```

Convert it to a store file:

```bash
cargo install vortex-rdf-cli
vortex-rdf-cli serialize -i people.ttl -o people.vortex
```

Then open that file and query it:

```java
import java.nio.file.Path;
import org.vortexrdf.VortexRdfStore;

String name = "<http://xmlns.com/foaf/0.1/name>";

try (VortexRdfStore store = VortexRdfStore.open(Path.of("people.vortex"))) {
    for (String[] quad : store.quads(null, name, null, null)) {
        System.out.println(quad[0] + " " + quad[2]);
    }
}

// <http://ex.org/alice> "Alice"
// <http://ex.org/bob> "Bob"
```

This page covers the main features. The [Javadoc](https://javadoc.io/doc/io.github.vortex-rdf/vortex-rdf) has the exact rules of every method.

## Reading quads

A pattern has four positions: subject, predicate, object and graph, in that order. Give the ones you know, and pass `null` for the others.

| To match | Pass |
| --- | --- |
| an IRI | `"<http://ex.org/alice>"` |
| a blank node | `"_:b0"` |
| a plain literal | `"\"Alice\""` |
| a literal with a language | `"\"Alice\"@en"` |
| a literal with a datatype | `"\"42\"^^<http://www.w3.org/2001/XMLSchema#integer>"` |
| the default graph | `""` |
| anything | `null` |

Pick the method that returns what you need:

| Method | Returns |
| --- | --- |
| `count` | the number of matches |
| `quads` | a list with one `String[]` per match: `{s, p, o, g}` |
| `iterateQuads` | an iterator over the same rows, for large results |

```java
store.count(null, name, null, null);    // 2
store.size();                           // 5
store.layout();                         // "dictionary"
store.indexes();                        // []
```

### Large results

`iterateQuads` reads up to 8,192 rows at a time, so the whole result is never in memory:

```java
import org.vortexrdf.QuadIterator;

try (QuadIterator rows = store.iterateQuads(null, name, null, null)) {
    while (rows.hasNext()) {
        System.out.println(rows.next()[2]);
    }
}
```

It can also be a Java stream:

```java
import java.util.stream.Stream;

try (Stream<String[]> rows = store.iterateQuads(null, name, null, null).stream()) {
    rows.map(quad -> quad[2]).forEach(System.out::println);
}
```

Pass a number after the pattern to change how many rows are read at a time.

### Errors

All exceptions are unchecked:

| Exception | Cause |
| --- | --- |
| `IllegalArgumentException` | a malformed term, or another invalid argument |
| `UncheckedIOException` | a file that can't be opened or read |
| `VortexException` | a file that isn't a store, or a call this store can't answer |
| `IllegalStateException` | a call on a store that is already closed |

## Probes

A `Probe` is a pattern that you can reuse and narrow. A probe never changes: each method returns a new one.

```java
import java.util.List;
import org.vortexrdf.Probe;

Probe names = Probe.of(null, name, null, null);

store.count(names);                                    // 2
store.quads(names.offset(1).limit(10));                // skip one match, then take up to 10
boolean found = store.count(names.limit(1)) > 0;       // true: there is at least one match
```

| Method | Effect |
| --- | --- |
| `limit(n)` | take at most `n` rows |
| `offset(n)` | skip the first `n` rows |
| `with(position, term)` | set one position of the pattern |
| `keep(position, codes...)` | accept only these [term codes](#term-codes-low-level) in a position |
| `keepRange(position, start, end)` | accept only the codes from `start` up to, but not including, `end` |

`countMany` counts several probes in parallel and returns the results in the same order:

```java
Probe alice = Probe.of("<http://ex.org/alice>", null, null, null);
store.countMany(List.of(names, alice));      // [2, 3]
```

## Files, memory and threads

A store reads from its file when needed. To load the whole file first, use `VortexRdfStore.open(path, true)`.

- **Never edit a file while it is open.** Replace it by renaming a new file over it.
- **Only open files you trust.** Their content is [not fully checked](../docs/file-format.md#10-what-a-file-must-satisfy).
- **Close stores and iterators,** best with try-with-resources. Closing a store waits for the calls in progress, then ends its iterators.
- **Share a store between threads,** but give each thread its own iterator.
- **Add an index for faster searches** by predicate or object alone: create the file with `--indexes secondary-by-copy`. The [Python README](../python/README.md#building-a-store) explains the layouts and indexes.
- **Linux memory settings.** Some [glibc settings](../docs/matching.md#memory-on-linux-with-glibc) can speed up repeated large reads. They affect the whole JVM, so you have to set them yourself.

## Term codes (low-level)

You don't need this section to read quads. It is for query engines and other programs that work through many matches.

A `dictionary` store gives each distinct term a number, its **code**. Its quads hold only codes. This is what `people.vortex` looks like inside:

```text
Dictionary            Quads (s p o g)

0  default graph      5 7 4 0    ex:alice  foaf:age    42
1  "Alice"            5 8 6 0    ex:alice  foaf:knows  ex:bob
2  "Bob"              5 9 1 0    ex:alice  foaf:name   "Alice"
3  25                 6 7 3 0    ex:bob    foaf:age    25
4  42                 6 9 2 0    ex:bob    foaf:name   "Bob"
5  ex:alice
6  ex:bob
7  foaf:age
8  foaf:knows
9  foaf:name
```

Numbers are faster to compare than text. You can match, filter and join with codes, and decode only the terms you need at the end.

- Codes are sorted by the type of the term, then by its value. That is why 25 comes before 42.
- A code only has a meaning in its own store.
- The other layouts have no codes: `dictionary()` is empty, and reads that use codes throw a `VortexException`.

### Encoding and decoding

```java
import org.vortexrdf.Probe.Position;
import org.vortexrdf.TermDictionary;

TermDictionary terms = store.dictionary().orElseThrow();

long knows = terms.encode("<http://xmlns.com/foaf/0.1/knows>");    // 8
terms.decode(6);                                                   // "<http://ex.org/bob>"
store.count(alice.with(Position.PREDICATE, knows));                // 1
```

- To put codes in a probe, use `with(position, code)` or `Probe.ofCodes(s, p, o, g)`. The code `VortexRdfStore.NONE` matches anything.
- A term that isn't in the store gets the code `VortexRdfStore.ABSENT`, which matches nothing.
- `decodeMany` decodes a whole array of codes in one call.

### Reading codes

`matchCodeChunks` writes the codes of a match into a buffer that you reuse. Each row takes 32 bytes, 8 for each position:

```text
byte   0           8           16          24          32
       | subject   | predicate | object    | graph     | next row
```

This collects the codes of Alice's friends. They are objects, so each one starts at byte 16 of its row:

```java
import java.nio.ByteBuffer;
import java.nio.ByteOrder;
import java.util.stream.LongStream;
import org.vortexrdf.CodeChunks;

int batch = 4096;
ByteBuffer rows = ByteBuffer.allocateDirect(batch * VortexRdfStore.ROW_BYTES)
        .order(ByteOrder.nativeOrder());

LongStream.Builder friends = LongStream.builder();
try (CodeChunks chunks = store.matchCodeChunks(alice.with(Position.PREDICATE, knows))) {
    for (int count; (count = chunks.next(rows, batch)) > 0; ) {
        for (int row = 0; row < count; row++) {
            friends.add(rows.getLong(row * VortexRdfStore.ROW_BYTES + 16));
        }
    }
}
```

For a single page, `matchCodes(probe, rows, batch)` fills the buffer once. Don't use it to go through a long match, because every call has to find its page again.

### Narrowing a match with `keep`

Use `keep` to let the result of one match narrow the next. This reads the names of the friends found above:

```java
store.quads(names.keep(Position.SUBJECT, friends.build().toArray()));    // only Bob's name
```

### Filtering codes

`filterCodes` tests a condition, like a SPARQL `FILTER`, on a sorted array of codes without duplicates:

```java
import org.vortexrdf.TermPredicate;

// All the literals in the store
TermDictionary.CodeRange literals = terms.ranges().literals();
long[] candidates = LongStream.range(literals.start(), literals.end()).toArray();

// The quads with a number over 30: only Alice's age, 42
TermPredicate over30 = TermPredicate.of("num_gt", "30");
long[] passed = terms.filterCodes(over30, candidates).passed();
store.quads(Probe.of(null, null, null, null).keep(Position.OBJECT, passed));
```

| A code in | Means | So |
| --- | --- | --- |
| `passed()` | the term meets the condition | keep it |
| `undecided()` | the store can't tell for certain | test the term yourself |
| neither | the term doesn't meet the condition | drop it |

These are the conditions:

| Condition | Argument |
| --- | --- |
| `is_iri`, `is_literal`, `is_blank` | none: pass `""` |
| `datatype` | a datatype IRI |
| `lang` | a language tag, such as `"en"` |
| `lang_matches` | a language: `"en"` also matches `en-gb`, and `"*"` matches any |
| `num_lt`, `num_le`, `num_gt`, `num_ge`, `num_eq`, `num_ne` | a number, such as `"30"` |
| `date_lt`, `date_le`, `date_gt`, `date_ge`, `date_eq`, `date_ne` | an `xsd:date`, such as `"2024-05-01"`, or the whole literal |
| `datetime_lt`, `datetime_le`, `datetime_gt`, `datetime_ge`, `datetime_eq`, `datetime_ne` | an `xsd:dateTime`, such as `"2024-05-01T12:00:00Z"`, or the whole literal |
| `contains`, `strstarts`, `strends` | a literal in quotes, such as `"\"li\""` |
| `str_prefix` | plain text, such as `"Al"` |
| `regex` | a pattern. Add `.flags("i")` to ignore case. |

The text conditions (the last three rows) have two more options. `.caseMap(TermPredicate.CaseMap.LOWER)`, or `UPPER`, changes the text to that case first. `.asStr(true)` reads any term as text, like SPARQL's `STR()`.

Two dates, or two dateTimes, that both have a timezone compare as instants, a date by its first moment. Two that both have none compare in local time. Where only one has a timezone, the term is undecided.

`filterCodesAll` tests several conditions together, such as both ends of a range, and reads each term only once:

```java
List<TermPredicate> inTwenties = List.of(
        TermPredicate.of("num_ge", "20"),
        TermPredicate.of("num_lt", "30"));
terms.decodeMany(terms.filterCodesAll(inTwenties, candidates).passed());    // only 25
```

For how a store finds the rows of a probe, and the settings to measure it, see [How a probe finds rows](../docs/interfaces.md#how-a-probe-finds-rows) and [Inspecting a query plan](../docs/interfaces.md#inspecting-a-query-plan).

## View statistics

`viewStatistics` tells you how large a result can be before you read it. Query planners use this to decide what to run first:

```java
import org.vortexrdf.ViewStatistics;

ViewStatistics stats = store.viewStatistics(names);

stats.rows().upperBound();                 // 2: there are at most this many matches
stats.rows().exact();                      // 2, or null if only the upper bound is known
stats.distinctCounts()[0].upperBound();    // 2: at most this many different subjects
```

`distinctCounts()` has one entry per position. An entry is `null` when the store knows nothing without reading. See [what a view promises](../docs/interfaces.md#3-what-a-view-promises-before-it-is-read) for the details.

## Cancelling reads

A `CancelToken` stops a read from another thread. This stops a count that takes longer than five seconds:

```java
import java.util.concurrent.*;
import org.vortexrdf.CancelToken;

CancelToken token = new CancelToken();
ScheduledExecutorService timer = Executors.newSingleThreadScheduledExecutor();
timer.schedule(token::cancel, 5, TimeUnit.SECONDS);
try {
    System.out.println(store.count(names, token));    // 2
} catch (CancellationException e) {
    System.out.println("took too long");
} finally {
    timer.shutdownNow();
}
```

One token can stop any number of reads. Every method that reads a probe accepts one as its last argument, except `quads`. Use `iterateQuads(names, 8192, token)` instead.

## Native library

The library in the jar is all you need on the systems listed [above](#install). To use another one, tell Vortex-RDF where it is. It takes the first of these that it finds:

1. The system property `vortexrdf.library`, with the path to the library
2. The environment variable `VORTEX_RDF_JNI_LIB`, with the same path
3. The library in the jar
4. `vortex_rdf_jni` on the `java.library.path`

The library in the jar is unpacked into a private folder in `java.io.tmpdir`. If that location doesn't allow running code (`noexec`), set `-Djava.io.tmpdir` to one that does.

## Development

Build the native library and the jar from a checkout of this repository:

```bash
cargo build --release -p vortex-rdf-java    # target/release/libvortex_rdf_jni.so
cd java && mvn package -DskipTests          # java/target/vortex-rdf-X.Y.Z.jar
```

On macOS the library is called `libvortex_rdf_jni.dylib`, and on Windows `vortex_rdf_jni.dll`. A jar that you build yourself doesn't include it, so pass its path:

```bash
java -Dvortexrdf.library=/path/to/libvortex_rdf_jni.so -cp vortex-rdf-X.Y.Z.jar:. MyApp
```

The Java tests read stores that are built first:

```bash
cargo build -p vortex-rdf-java
cargo run -p vortex-rdf-java --example fixtures -- java/target/fixtures
cd java && mvn test    # uses the library in target/debug
```

`scripts/ci-check.sh java-tests` runs these steps, checks the Javadoc and tests the library inside the jar. The Rust side has its own tests: `cargo test -p vortex-rdf-java`.

Benchmarks live in [bench/](bench/README.md).

## License

MIT
