# Vortex-RDF for Java
[![Maven Central](https://img.shields.io/maven-central/v/io.github.vortex-rdf/vortex-rdf.svg)](https://central.sonatype.com/artifact/io.github.vortex-rdf/vortex-rdf)

Convert RDF files to [Vortex-RDF](../README.md) stores and query them from Java 17 or later, without loading the whole dataset into memory. `fromRdf` builds a store in memory from RDF already in memory, with no file. An open store is read-only: to change a dataset, write its file anew. The [command line tool](../README.md#quick-start), [Python](../python/README.md) and [JavaScript](../js/README.md) open the files Java writes, and the other way round.

### Contents

- [Install](#install)
- [Quick start](#quick-start)
- [Writing a store](#writing-a-store)
- [Building a store in memory](#building-a-store-in-memory)
- [Reading quads](#reading-quads)
- [Probes](#probes)
- [Files, memory and threads](#files-memory-and-threads)
- [Term codes](#term-codes-low-level)
- [View statistics](#view-statistics)
- [Cancelling](#cancelling-reads-and-builds)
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

Convert it to a store file, then open that file and query it:

```java
import java.nio.file.Path;
import java.util.List;
import org.vortexrdf.VortexRdfStore;

String name = "<http://xmlns.com/foaf/0.1/name>";

VortexRdfStore.serializeRdf(Path.of("people.ttl"), Path.of("people.vortex"), List.of());   // RDF file -> .vortex file
try (VortexRdfStore store = VortexRdfStore.open(Path.of("people.vortex"))) {
    for (String[] quad : store.quads(null, name, null, null)) {
        System.out.println(quad[0] + " " + quad[2]);
    }
}

// <http://ex.org/alice> "Alice"
// <http://ex.org/bob> "Bob"
```

This page covers the main features. The [Javadoc](https://javadoc.io/doc/io.github.vortex-rdf/vortex-rdf) has the exact rules of every method.

## Writing a store

```java
VortexRdfStore.serializeRdf(input, output, indexes);                          // the extension's format, the dictionary layout
VortexRdfStore.serializeRdf(input, output, format, layout, indexes, cancel);  // a null format is the extension's, a null cancel none
```

`serializeRdf` reads the RDF file `input` and writes it as the store file `output`: the file the CLI and Python's `serialize_rdf` write of the same input and options, byte for byte, unless the input leaves blank nodes unnamed (Turtle's `[]`), which every parse labels anew. The file is written beside `output` and renamed into place once it is whole, so a build that fails or is cancelled leaves no partial file and a store already there as it was. A store file the process cannot write (a read-only file) is never replaced: the call raises `UncheckedIOException`. On Linux and macOS rebuilding a path that an open store has mapped is safe: the open store keeps reading the file it mapped. On Windows the rename is refused while a store has the file mapped, so the rebuild raises `UncheckedIOException` until that store is closed.

- **`format`**: `"ntriples"`, `"nquads"`, `"turtle"`, `"trig"`, `"n3"`, `"rdfxml"` or `"jsonld"`, or a short alias (`nt`, `nq`, `ttl`, `rdf`, `xml`); detected from the input's extension when `null`.
- **`layout`**: `"dictionary"`, the default and the fastest to query, with the [term codes](#term-codes-low-level) and what builds on them; `"default"`, all four terms as N-Triples strings; or `"typed-object"`, the object split into kind, value, datatype and language columns.
- **`indexes`**: secondary access paths, each costing extra space. `"secondary-by-reference"` adds sorted predicate and object columns with row-id back-references, so a pattern binding only a predicate or an object is located by binary search instead of a scan. `"secondary-by-copy"` adds two complete copies of the quads, sorted by `(p, o, s, g)` and `(o, s, p, g)`, which give predicate- and object-bound patterns the sorted access path subjects have.

A build holds its memory outside the Java heap (`-Xmx` does not bound it), within a budget of 1 GiB, or of what the environment variable `VORTEX_RDF_BUILD_MEMORY` sets (`512M`, say); builds running at once each take a budget of their own. A JSON-LD document that is one object, rather than an array of nodes, comes on top of it: the parser holds all of it first, several times the file's size. What does not fit the budget is sorted on disk, in a hidden directory beside `output`, or inside the directory `VORTEX_RDF_SPILL_DIR` names. That directory is removed when the build ends, however it ends; only a JVM that ends in the middle of a build leaves it behind, and the unfinished file beside `output`. [docs/serialization.md §6.1](../docs/serialization.md#61-the-memory-budget) gives the least budget each layout and index set builds under.

## Building a store in memory

```java
VortexRdfStore.fromRdf(text, format, indexes);                   // a String, the dictionary layout
VortexRdfStore.fromRdf(bytes, format, indexes);                  // a byte[] of UTF-8
VortexRdfStore.fromRdf(bytes, format, layout, indexes, cancel);  // a null cancel is none
```

`fromRdf` builds an open store from an RDF document already in memory, the answer to a `CONSTRUCT` query or a test's data say, with no file in between. Close it like any other store. It answers as the file `serializeRdf` writes of the same input does once `open(file, true)` has loaded it, but for the labels of blank nodes the input leaves unnamed, and takes the same names for its options; there is no extension to go by, so the format is always given.

```java
try (VortexRdfStore store = VortexRdfStore.fromRdf(response.body(), "turtle", List.of())) {
    store.count(null, "<http://xmlns.com/foaf/0.1/name>", null, null);
}
```

Build only from documents you trust, with either call: a few kilobytes of JSON-LD or RDF/XML made for it can end the JVM. A document's IRIs must be absolute, or relative to a base the document names itself; [docs/serialization.md §3.1](../docs/serialization.md#31-what-a-document-must-be) has what else it must be.

The build reads a `byte[]` where it is, so do not change it before the call returns. A `String` is encoded into a `byte[]` first, a second copy of the document while the build runs: give the bytes where you have them, and for another layout or a token. An array ends at 2 GiB; a longer document has to come from a file.

The memory budget is `serializeRdf`'s, with a JSON-LD document that is one object on top of it here too. A document of up to 1,048,576 quads leaves the disk alone, unless its terms outgrow the budget; a larger one is sorted on disk while it is built, inside the system's temporary directory (`TMPDIR`, not `java.io.tmpdir`) or the one `VORTEX_RDF_SPILL_DIR` names. The finished store is held outside the Java heap too, and the budget does not bound it: a `default` or `typed-object` store holds its terms uncompressed, which reads faster and takes many times the memory of the same store loaded from its file. Java has no call to save a built store: to keep one, write its file with `serializeRdf`.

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
| `IllegalArgumentException` | a malformed term, an unknown format, layout or index name, a memory budget that is no size or too small for the build, a document in a `String` with an unpaired surrogate, which UTF-8 cannot spell, or another invalid argument |
| `UncheckedIOException` | a file that can't be opened, read or written |
| `VortexException` | RDF that doesn't parse, a file that isn't a store, or a call this store can't answer |
| `IllegalStateException` | a call on a store that is already closed |
| `OutOfMemoryError` | an answer the JVM has no memory for |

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
| `keepRanges(position, ranges)` | accept only the codes in one of several [`TermDictionary.CodeRange`s](#filters-over-code-ranges), given in any order. An empty list accepts nothing. |

`countMany` counts several probes in parallel and returns the results in the same order:

```java
Probe alice = Probe.of("<http://ex.org/alice>", null, null, null);
store.countMany(List.of(names, alice));      // [2, 3]
```

## Files, memory and threads

A store reads from its file when needed. To load the whole file first, use `VortexRdfStore.open(path, true)`.

- **Never edit a file while it is open.** Replace it by renaming a new file over it, as `serializeRdf` does.
- **Only open files you trust.** Their content is [not fully checked](../docs/file-format.md#10-what-a-file-must-satisfy).
- **Close stores and iterators,** best with try-with-resources. Closing a store waits for the calls in progress, then ends its iterators.
- **Share a store between threads,** but give each thread its own iterator.
- **Add an index for faster searches** by predicate or object alone: create the file with the `secondary-by-copy` index. [Writing a store](#writing-a-store) explains the layouts and indexes.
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

### Filters over code ranges

`filterRanges` and `filterRangesAll` decide the same conditions for the whole dictionary, with no candidate list, from the order of its codes: `passed()` and `undecided()` are ascending lists of half-open `CodeRange`s, and a code in neither fails. A numeric or date `FILTER` so becomes a keep with no term decoded:

```java
Probe ages = Probe.of(null, "<http://xmlns.com/foaf/0.1/age>", null, null);

TermDictionary.FilteredRanges below = terms.filterRanges(TermPredicate.of("num_lt", "42"));
store.count(ages.keepRanges(Position.OBJECT, below.passed()));         // 1: Bob, who is 25
Probe open = ages.keepRanges(Position.OBJECT, below.undecided());      // the rows left to test
```

An undecided code is one whose term or value has to be read, or that a full SPARQL engine must judge, such as a number past the stored range. The engine tests it: it runs `filterCodes` over the undecided codes its rows hold, and its own evaluator over those `filterCodes` leaves undecided.

### Type sections

`sections()` tells which codes are of which type:

```java
import org.vortexrdf.TermClass;
import org.vortexrdf.TypeSection;
import org.vortexrdf.TypeSections;

TypeSections sections = terms.sections();
for (TypeSection section : sections.list()) {
    System.out.println(section.termClass() + " " + section.label() + " " + section.codes());
}
// one of the lines: NUMERIC http://www.w3.org/2001/XMLSchema#integer [3, 5)

sections.find(TermClass.NUMERIC, "http://www.w3.org/2001/XMLSchema#integer");    // Optional<TypeSection>
```

- It answers the dictionary's `TypeSections`: a `TypeSection` per term class and language tag or datatype, in code order, each with its `index()`, `termClass()`, `label()` (the tag or the datatype IRI), `codes()`, the `valued()` part of them in value order and the `tail()` of terms without a value, the value `column()` and `columns()` they fill, and `hasLongFractions()`.
- `sectionOfCode`, `find`, `sectionsOfClass` and `langRange` (whose answer is `passed()` and `undecided()`, as `langMatches` decides) look sections up.
- The store holds them in memory, so no lookup reads the file. `list()` still answers after the store is closed, and a lookup raises `IllegalStateException`.

### Values by code

`valuesOfCodes` and `valuesOfRange` read the values of literals by code, so an aggregate or an expression takes a number or a date with no term decoded:

```java
import org.vortexrdf.CodeValues;
import org.vortexrdf.ValueColumn;

CodeValues numbers = terms.valuesOfCodes(ValueColumn.INT, candidates);    // a row a code, in the list's order
long[] values = numbers.longs();                                          // 0 at a null row
long sum = 0;
for (int row = 0; row < numbers.length(); row++) {
    if (numbers.isValid(row)) {    // false where the code has no value in the column
        sum += values[row];
    }
}
// sum is 67: 25 + 42

// A whole section's values, in value order
for (TypeSection section : sections.sectionsOfClass(TermClass.NUMERIC)) {
    CodeValues all = terms.valuesOfRange(section.column().get(), section.valued());
}
```

- One accessor reads a column's values, as the array of its type, a value a row: `booleans()` for `BOOLEAN`; `longs()` for `INT`, and for `DATETIME` in microseconds from 1970 (in UTC where the dateTime has a timezone, else in local time); `floats()` for `FLOAT`; `doubles()` for `DOUBLE` and `NUMBER`; `ints()` for `DATE`, in days from 1970, the day as written; `shorts()` for `TZ_OFFSET`, in minutes east of UTC. Another column's accessor raises `IllegalStateException`. `validity()` tells a null row, which holds 0 or `false`, from a value.
- A `DECIMAL` is a signed 128-bit whole number of 10^-`scale()`: `decimal(row)` is the exact `BigDecimal`, `null` at a null row, and `decimalWords()` the numbers themselves, two longs a row, the low word first.
- A code outside the dictionary, a negative one or a reversed range raises `IllegalArgumentException`, and so does a read of more rows than an array holds: 2147483639, or 1073741819 for `DECIMAL`. Read such a range in parts.

### Aggregates

`Columns` holds the kernels of a grouped aggregate, static calls that run over whole columns in native code: `groupIds` numbers the rows of one or more key columns by group, as first seen, and `foldByGroup` folds a value a row into the partials of each group. With the subjects and objects of a match in a `long[]` each, this is `SELECT ?s (SUM(?o) AS ?sum) (MIN(?o) AS ?min) ... GROUP BY ?s` over integers:

```java
import org.vortexrdf.Columns;
import org.vortexrdf.GroupFold;
import org.vortexrdf.GroupIds;
import org.vortexrdf.SelectionSums;

// The subject and object codes of all five quads
long[] subjects = { 5, 5, 5, 6, 6 };
long[] objects = { 4, 6, 1, 3, 2 };

GroupIds keys = Columns.groupIds(subjects);                                   // groupIds(subjects, graphs) groups by both
CodeValues operands = terms.valuesOfCodes(ValueColumn.INT, objects);          // a value a row, null where it is no integer
GroupFold fold = Columns.foldByGroup(operands, keys.ids(), keys.groups());
long[] sums = fold.sums().get().longs();                                      // empty for a type with no sum
for (int group = 0; group < fold.length(); group++) {
    long subject = subjects[(int) keys.firstRows()[group]];                   // the group's key
    if (fold.counts()[group] > 0) {                                           // else no row of it holds a value
        long min = objects[(int) fold.least()[group]];                        // the code of its least value
        System.out.println(subject + " " + sums[group] + " " + min);
    }
}
// 5 42 4
// 6 25 3

// Sums over lists of rows, which may overlap, or over every row but each list:
// here all but row 0, then all but rows 1 and 2
SelectionSums others = Columns.sumSelections(operands, new long[] { 0, 1, 2 }, new long[] { 0, 1, 3 }, true);
others.sums().get().longs();    // [25, 67]
```

- The values are a `CodeValues`, whose own validity applies, or computed ones in a `long[]`, a `float[]` or a `double[]` beside a `boolean[]` validity, `null` where every row holds a value. A decimal is folded as the `CodeValues` that holds it: its words in a `long[]` would be summed as integers.
- A row is null where its validity is `false` or its value is NaN, and counts in `nulls()` alone. `least()` and `greatest()` are rows, the first of equal values, `-1` for a group with no value.
- `sums()` is a `ValueSums`, read by the accessor of the values' type as a `CodeValues` is (`longs()`, `floats()`, `doubles()`, or `decimal(row)` and `decimalWords()` with the values' `scale()`), and empty for booleans, dates and timezone offsets. A float sum adds in row order in the values' own type. An integer sum wraps, and `overflowed()` is `true` where the exact sum does not fit, so sum that group again as a `BigInteger`.
- `sumSelections(values, rows, offsets, allBut)` answers the counts, nulls and sums, by the same rules, of selections of rows: selection `i` is the rows `rows[offsets[i]]` to `rows[offsets[i + 1]]`, exclusive, a float sum adding them in the order listed, or with `allBut` every row but those, which then strictly ascend (each listed row is above the one before it).
- They are partials: promoting one datatype to another, dividing an `AVG` and what an unbound operand does to its group stay with the caller.
- What does not fit together (lengths that differ, a group id not below `groups`, a row the values do not have) raises `IllegalArgumentException`.

### A column's bounds and value counts

`matchCodeBounds` and `matchValueCounts` read one position of a probe's rows without handing the rows over, so `MIN`, `MAX`, `COUNT` and `SUM` of a pattern's variable take no loop over its rows:

```java
import java.util.Optional;
import org.vortexrdf.CodeBounds;
import org.vortexrdf.ValueCounts;

Optional<CodeBounds> ends = store.matchCodeBounds(ages, Position.OBJECT);    // least() 3 and greatest() 4, empty for no row
ValueCounts ageCounts = store.matchValueCounts(ages, Position.OBJECT);       // codes() [3, 4] ascending, counts() [1, 1] their rows
```

- Both take any probe, with its keeps and window, and count rows: a sum over the position is each code's value (`valuesOfCodes`) times its count.
- Codes rank terms by type, then by value, so the bounds are the least and the greatest value only within the `valued()` codes of one `TypeSection`.
- A probe with no row has empty bounds and no codes. On a store without codes both throw a `VortexException` instead.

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

## Cancelling reads and builds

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

A cancel of `matchCodeBounds` or `matchValueCounts` lands before the call, while the call waits for data, or, on file, between blocks of 65,536 matching rows of a pass, or of the codes whose searches cost as much (the value counts alone search); on a store in memory the read runs in one step, so a cancel stops it only before it starts.

The longer `serializeRdf` and `fromRdf` take a token too. A cancel stops a build at the next quad while it reads its input, and `serializeRdf` at the next wait while it writes the store. The parse of a JSON-LD document that is one object is finished first, and so is what follows the input: `serializeRdf`'s sort, and all the rest of a `fromRdf`, each a second or two for a few million quads. The call then throws `CancellationException`, with nothing of the build left behind and a store already at `output` as it was.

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

The Java tests read an RDF file and stores that are built first:

```bash
cargo build -p vortex-rdf-java
cargo run -p vortex-rdf-java --example fixtures -- java/target/fixtures
cd java && mvn test    # uses the library in target/debug
```

`scripts/ci-check.sh java-tests` runs these steps, checks the Javadoc and tests the library inside the jar. The Rust side has its own tests: `cargo test -p vortex-rdf-java`.

Benchmarks live in [bench/](bench/README.md).

## License

MIT
