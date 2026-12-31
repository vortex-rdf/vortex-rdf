# Vortex-RDF for JavaScript
[![npm](https://img.shields.io/npm/v/@vortex-rdf/vortex-rdf-store.svg)](https://www.npmjs.com/package/@vortex-rdf/vortex-rdf-store)

JavaScript bindings for [Vortex-RDF](https://github.com/vortex-rdf/vortex-rdf), a columnar RDF store format built on Vortex: [`vortex-rdf-core`](https://crates.io/crates/vortex-rdf-core) compiled to WebAssembly, exposed through an RDF/JS-shaped API that builds stores from RDF text or quads, queries them with lazy zero-copy quads, and round-trips them through `.vortex` bytes. A store never changes once built.

## Install

```bash
npm install @vortex-rdf/vortex-rdf-store
```

The package is ESM-only (no CommonJS `require`) and works identically in Node.js and browsers: the same `import` resolves to a Node entry point (reads the `.wasm` file off disk with `node:fs`) or a browser one (`fetch` via `import.meta.url`), and both await the wasm module's initialization.

> **Bundler note:** both entry points use top-level `await`. Vite and Rollup
> support this by default; webpack 5 needs
> `experiments: { topLevelAwait: true }` enabled in its config.

## Quick start

```javascript
import { VortexRdfStore, serializeRdf } from '@vortex-rdf/vortex-rdf-store';

const bytes = await serializeRdf('<http://ex/s> <http://ex/p> "o" .', 'turtle');
const store = await VortexRdfStore.fromBytes(bytes);
for await (const quad of store.match(null, 'http://ex/p', null, null)) {
  console.log(quad.subject.value, quad.object.value);
}
```

## Reading quads

### Loading data

```typescript
import { VortexRdfStore } from '@vortex-rdf/vortex-rdf-store';
import { Readable } from 'node:stream';
import type { Quad, Stream } from '@rdfjs/types';

// From RDF text. Formats: `ntriples`, `nquads`, `turtle`, `trig`, `n3`, `rdfxml`, `jsonld`
// (plus the short aliases `nt`, `nq`, `ttl`, `rdf`, `xml`).
const store = await VortexRdfStore.fromString(ttlData, 'turtle');

// From RDF/JS quads: an array ...
const quads: Quad[] = [...];
const store = await VortexRdfStore.fromQuads(quads);

// ... or any RDF/JS Stream<Quad>
const quadStream: Stream<Quad> = Readable.from(quads, { objectMode: true });
const store = await VortexRdfStore.fromQuads(quadStream);

// From Vortex bytes (e.g., fetched from a server)
const store = await VortexRdfStore.fromBytes(vortexBytes);
```

`layout()` and `indexes()` report what a store was built with, as the same kebab-case names `BuildOptions` takes (`store.layout()` is `'dictionary'`; `store.indexes()` is an array such as `['secondary-by-reference']`).

### Querying

`match` implements the RDF/JS [`Source.match`](https://rdf.js.org/stream-spec/#source-interface) contract. It takes a `(subject, predicate, object, graph)` pattern — `null`/`undefined` or an RDF/JS `Variable` for a wildcard position, a bare string for a NamedNode IRI (in a pattern only, never inside a quad), a number for a term's code (see [Term codes](#term-codes-low-level)) — and returns **synchronously** an RDF/JS `Stream<Quad>`:

```javascript
store.match(null, myPredicate, null, null)
  .on('data', (quad) => console.log(`${quad.subject.value} -> ${quad.object.value}`))
  .on('end', () => console.log('done'));
```

The returned stream also implements `Symbol.asyncIterator`, so it can be consumed with `for await` (in TypeScript, cast to `AsyncIterable<Quad>` since the declared type is `Stream<Quad>`):

```javascript
for await (const quad of store.match(null, myPredicate, null, null)) {
  console.log(quad.object.value);
}
```

The stream is incremental: it reads the match 8,192 rows at a time, in `getQuads`' order, and reads the next chunk only once the last one's quads are taken (by `data` events, `read()` or `for await`). It reads the store as it was when `match` was called, so a `free()` while the stream is consumed does not change the quads it yields. A read that fails later is the stream's `error` event; leaving a `for await` early releases the stream. `end` arrives once the quads are consumed, through `data` events, `read()` or `for await`, so a stream nobody reads never ends. A stream holds its match, the store as it was when `match` was called, until it is consumed, `destroy()`ed or garbage-collected; `destroy()` is a method of the returned stream object, though `@rdfjs/types`' `Stream` type does not declare it.

`getQuads` is the array-returning counterpart (synchronous — no read path performs I/O, so there is nothing to await), and `countQuads` answers from the match's row selection without materializing a quad:

```javascript
const quads = store.getQuads(null, myPredicate, null, null);
const n = store.countQuads(null, myPredicate, null, null);
```

`match`, `getQuads` and `countQuads` take an optional fifth argument, `{ keep, offset, limit }`, that narrows the match inside the store before any quad is read: `store.getQuads(null, myPredicate, null, null, { limit: 10 })` reads the match's first ten quads. A window works on every layout; a `keep` selects rows by term code ([Term codes](#term-codes-low-level)).

**Quads are lazy and zero-copy.** `match`/`getQuads` hand back quads backed by the store's columnar data. A term's string is decoded only when you read `.value`/`.termType`, and then interned, so iterating, counting, filtering, and `.equals` never materialize strings you don't use. Under the default `dictionary` layout, `.equals` between terms of the same store is an integer code compare (no decoding at all).

The quads implement the RDF/JS `Quad`/`Term` interface (`.subject.value`, `.equals`, …) and interoperate with foreign RDF/JS terms via `.equals` in both directions. They are lazy views into the producing store, so — unlike a plain data object — don't `structuredClone` them or rely on enumerating own properties.

Test membership of a single quad with `has` (an exact four-component lookup) and read the quad count with `size`; both are synchronous, like `getQuads` and `countQuads`:

```javascript
if (store.has(myQuad)) {
  console.log('present');
}
console.log(store.size());
```

An invalid pattern term, or a malformed quad object given to `has`, throws a `TypeError`; a malformed quad object given to `fromQuads` rejects with one. Every quad entry point (`has`, and `fromQuads` on an array or a stream) validates a quad by one rule: each term must be an RDF/JS term object (a bare string is not one) of its position's kind, and its IRI, blank-node label, language tag or datatype IRI must be valid. An absent graph is the default graph. `fromQuads` names a malformed quad by its index in the array, or by its position in a stream.

Errors follow Node's convention: a `TypeError` for an argument of the wrong kind or shape (a term, quad or option of the wrong type, or a format, layout or index name the store does not know), a `RangeError` for a number outside its argument's range (a term code, a row count), and an `Error` for what the store cannot do, such as reading a code on a store whose rows aren't code-addressable or opening bytes that are no store.

### RDF text out

```javascript
const turtle = await store.toRdf('turtle');   // any supported format name
```

## Term codes (low-level)

Under the default `dictionary` layout, terms are stored as `u64` codes into a term dictionary sorted by type and then by value: a code is its term's rank there, so codes compare as their terms' types and values do, not as their spellings. Codes cross into JS as plain numbers, exact up to `Number.MAX_SAFE_INTEGER` (2^53 − 1): `decode` throws a `TypeError` for a value that is not a number and a `RangeError` for one that is no such integer, and a code past it throws rather than rounding. `termDict()` is the one door to code↔term translation: it returns an immutable `TermDict` handle, or `undefined` when the store's rows aren't code-addressable (a non-dictionary layout):

```javascript
const dict = store.termDict();   // TermDict | undefined
if (dict) {
  const code = dict.encode('<http://schema.org/name>');  // VortexRdfStore.ABSENT if absent
  if (code !== VortexRdfStore.ABSENT) {
    console.log(dict.decode(code));                      // '<http://schema.org/name>'
  }
}
```

`decode`/`encode` speak N-Triples term strings — `<iri>`, `_:blank`, `"lit"@lang`, `"lit"^^<dt>`, and `''` for the default graph. `encode` also takes the variant spellings of those — an IRI without angle brackets, an `xsd:string`-typed literal, an upper-case language tag, `default` or `[]` for the default graph — and returns the stored form's code; a malformed term throws. The handle keeps decoding correctly after the store is freed, because it retains the dictionary its codes address. It is a wasm-side handle — call `free()` when done (also wired to `Symbol.dispose`, so `using` disposes it automatically).

A pattern position takes a code as a plain number, so code-space joins can probe the store without decoding: `store.countQuads(subjectCode, null, null, null)`. A code past the dictionary, or one no quad holds at that position, matches nothing, and a number that is no code (negative, fractional, past 2^53 − 1) throws a `RangeError`. For a term the dictionary lacks, `encode` answers `VortexRdfStore.ABSENT` (`Number.MAX_SAFE_INTEGER`), a code past every dictionary, so its answer can be bound as it is: an absent term matches no quad. A code needs code-addressable rows: without them `getQuads` and `countQuads` throw for a code, `match`'s stream errors, and `matchCodes` and its chunked and batched forms answer `null`.

`matchCodes` is its pattern-matching counterpart: it resolves a pattern to the matched rows' raw term codes — four columnar `Float64Array`s `{ s, p, o, g }` of exact integer codes plus a `length` — without materializing any term strings, and returns `null` under the same conditions `termDict()` returns `undefined`:

```javascript
const cols = store.matchCodes(null, myPredicate, null, null);
if (cols) {
  console.log(cols.length, dict.decode(cols.o[0]));
}
```

`match`/`getQuads` are the supported way to read quads; `matchCodes` is the low-level path for callers that join, count and de-duplicate in code space and decode each distinct term once.

Every read of a pattern (`match`, `getQuads`, `countQuads`, `matchCodes`, `matchCodeChunks`, and the [two reads of one column](#aggregates)) takes an optional last argument that narrows the match inside the store, before any row is gathered. `keep` keeps, per position, the rows whose code is in a code set — a `Float64Array` (a column `matchCodes` returned, say) or an array of codes — or in a code range, an object `{ start, end }` holding the codes `start <= code < end`, or in one of an array of such ranges, given in any order (what [`filterRanges`](#filters-over-code-ranges) answers); an empty array keeps nothing. `offset` and `limit` then window the kept rows: a window that cuts rows takes them in the match's order (a `secondary-by-copy` index's for a pattern it serves, else base row order, as for a set of subjects kept of such a pattern that the store locates in its base), while a `limit` that cannot cut a row (no `offset`, and at least the match's row count, or a bound on it, known without reading) returns the match as it is, in the order the call without a limit returns. `countQuads(…, { limit: 1 })` is an existence test. A keep needs code-addressable rows: without them `matchCodes` and `matchCodeChunks` answer `null` as always, `getQuads` and `countQuads` throw for a keep, and `match`'s stream errors. A window works on every layout:

```javascript
const people = store.matchCodes(null, rdfType, foafPerson, null);
if (people) {
  const named = store.countQuads(null, foafName, null, null, { keep: { s: people.s } });
  const page = store.matchCodes(null, foafName, null, null, { keep: { s: people.s }, offset: 100, limit: 100 });
}
```

`matchCodeChunks` reads the same columns in chunks: a synchronous iterable of `{ s, p, o, g, length }` chunks of at most `batchRows` rows (8,192 by default), in `matchCodes`' order, each holding a `Float64Array` copy of only the `columns` you name. It takes `matchCodes`'s options plus `columns`, `batchRows` and an `AbortSignal` as `signal`, and returns `null` where `matchCodes` does. Each pull reads one chunk, so the work stops when the pulls stop. Once the signal aborts, the next pull throws its `reason` (an `AbortError` unless `abort(reason)` gave another), as `signal.throwIfAborted()` would, so a loop it stops cannot pass for one that ran to the end; a signal aborted before the call makes the call throw it, without resolving the match. The iterable's wasm-side handle is freed at its end, when a `for…of` leaves it early, and by `using`:

```javascript
for (const chunk of store.matchCodeChunks(null, foafKnows, null, null, { columns: ['s', 'o'] }) ?? []) {
  join(chunk.s, chunk.o, chunk.length);
}
```

`matchCodesMany` answers a batch of probes, each an array `[s, p, o, g]` or an object `{ s, p, o, g, keep, limit, offset }`, as an iterable of per-probe `{ s, p, o, g, length }` columns in input order (`null` for each where `matchCodes` answers `null`, and then no probe runs); `countQuadsMany` returns the probes' counts as an array, on every layout. Every probe is parsed before any runs, and each `next()` answers one probe, so the work stops when the pulls stop. A chunk or batch iterable reads the store as it was when the call was made, freed since or not, and holds the store's rows until it is done.

### Filters over code ranges

Codes rank terms by type and then by value, so a numeric or date `FILTER` passes a few ranges of codes. `filterRanges` answers them for the whole dictionary, with no term decoded, as `passed` and `undecided`, two ascending arrays of half-open `{ start, end }` ranges; a code in neither fails. `passed` goes into a `keep` as it is:

```javascript
const { passed, undecided } = dict.filterRanges({ kind: 'num_lt', arg: '42' });
const n = store.countQuads(null, foafAge, null, null, { keep: { o: passed } });  // the rows that pass

// The rows left to test: decode each distinct undecided code once.
const open = store.matchCodes(null, foafAge, null, null, { keep: { o: undecided } });
const alsoPass = [...new Set(open.o)].filter((code) => myFilter(dict.decode(code)));

// A conjunction, ?age >= 18 && ?age < 42, is an array.
dict.filterRanges([{ kind: 'num_ge', arg: '18' }, { kind: 'num_lt', arg: '42' }]);
```

An undecided code is one whose term or value has to be read, or that a full SPARQL engine must judge, such as a number past the stored range: decode the undecided codes your rows hold and test their terms, as `myFilter` does. A predicate is a plain object `{ kind, arg, flags, case, asStr }`. Its kinds test a term's kind, datatype or language, compare numbers, dates and dateTimes, or search a text (`contains`, `regex`, …), and the last three keys are the text kinds' options; the `TermPredicate` type documents each. A malformed predicate throws a `TypeError`.

`sections()` answers which codes are of which type, as an array of plain objects in code order, one per term class and language tag or datatype: its `index`, `termClass`, `label` (the tag or the datatype IRI), `codes`, the `valued` part of them in value order and the `tail` of terms without a value, the value `column` and `columns` they fill, and `hasLongFractions`. `sectionOfCode(code)`, `findSection(termClass, label)`, `sectionsOfClass(termClass)` and `langRange(range)` (as `langMatches` decides: `{ passed, undecided }`) look sections up:

```javascript
const integers = dict.findSection('numeric', 'http://www.w3.org/2001/XMLSchema#integer');
if (integers) {
  store.countQuads(null, foafAge, null, null, { keep: { o: integers.codes } });  // the rows with an xsd:integer
}
```

### Values by code

`valuesOfCodes(column, codes)` reads the values of literals by code, a row a code in the list's order, so an aggregate or an expression takes a number or a date with no term decoded; `valuesOfRange(column, { start, end })` reads them for a range of codes:

```javascript
import { foldByGroup } from '@vortex-rdf/vortex-rdf-store';

const ages = store.matchCodes(null, foafAge, null, null);
const numbers = dict.valuesOfCodes('int', ages.o);
numbers.values;    // a BigInt64Array, a row a code
numbers.validity;  // a byte a row, 0 where the code has no value in the column

// Their count and sum, every row in one group (see Aggregates below).
const { counts, sums } = foldByGroup(numbers, new Float64Array(numbers.length), 1);
console.log(counts[0], sums[0]);

// A whole section's values, in value order.
for (const section of dict.sectionsOfClass('numeric')) {
  dict.valuesOfRange(section.column, section.valued);
}
```

The answer is a plain object that JS owns, with nothing to free. `values` is the typed array of the column's type, 0 at a null row: BigInts for `int` and for `datetime` (microseconds from 1970), so that no value rounds. A `decimal` is a 128-bit whole number of 10^-`scale`, as two BigInts a row, the low word first: row `i`'s is `(values[2 * i + 1] << 64n) | BigInt.asUintN(64, values[2 * i])`. The `ValueArrays` type documents each column's array and unit. An unknown column, a code outside the dictionary or a reversed range throws a `TypeError`.

### Aggregates

`groupIds` and `foldByGroup` compute the partials of a grouped aggregate over whole columns, with no loop over the rows: `groupIds(columns)` numbers the rows of one or more key columns by group, as first seen, and `foldByGroup(values, groupIds, groups, validity?)` folds a value a row into each group's partials. This is `SELECT ?s (SUM(?o) AS ?sum) (MIN(?o) AS ?min) ... GROUP BY ?s` over integers:

```javascript
import { foldByGroup, groupIds, sumSelections } from '@vortex-rdf/vortex-rdf-store';

const rows = store.matchCodes(null, foafAge, null, null);
const { ids, firstRows } = groupIds([rows.s]);       // groupIds([rows.s, rows.g]) groups by both
const values = dict.valuesOfCodes('int', rows.o);    // a value a row, null where it is no integer
const fold = foldByGroup(values, ids, firstRows.length);
for (let group = 0; group < fold.length; group++) {
  if (fold.counts[group] > 0) {                      // else no row of it holds a value
    const subject = rows.s[firstRows[group]];        // the group's key
    const min = rows.o[fold.least[group]];           // the code of its least value
    console.log(dict.decode(subject), fold.sums[group], dict.decode(min));
  }
}

// Sums over lists of rows, which may overlap, or over every row but each list:
// here all but row 0, then all but rows 1 and 2.
const others = sumSelections(values, [0, 1, 2], [0, 1, 3], { allBut: true });
```

- The values are what `valuesOfCodes` or `valuesOfRange` answers, whose own validity applies, or computed ones in a `Uint8Array` (booleans), an `Int16Array`, an `Int32Array`, a `BigInt64Array`, a `Float32Array` or a `Float64Array`, with a `validity` of one byte a row, 0 at a null, if some rows hold no value. A decimal is folded only as the `CodeValues` that holds it: its words in a `BigInt64Array` would be summed as 64-bit integers.
- A row is null where its validity is 0 or its value is NaN, and counts in `nulls` alone. `least` and `greatest` are rows, the first of equal values, `-1` for a group with no value.
- `sums` is a typed array of the values' type, or `null` for booleans and for integers of 16 or 32 bits (dates and timezone offsets). A decimal's sums are two words each, as its values are, beside their `scale`. A float sum adds in row order in the values' own type, so a `Float32Array` sums in 32 bits. An integer sum wraps, and `overflowed` is 1 where the exact sum does not fit, so sum that group again in BigInts.
- `sumSelections(values, rows, offsets, { allBut, validity })` answers the counts, nulls and sums, by the same rules, of selections of rows: selection `i` is the rows `rows[offsets[i]]` to `rows[offsets[i + 1]]`, exclusive, a float sum adding them in the order listed; or with `allBut` every row but those, which then strictly ascend (each listed row is above the one before it).
- They are partials: promoting one datatype to another, dividing an `AVG` and what an unbound operand does to its group stay with the caller.
- A group id not below `groups`, a row the values do not have and a number that is no integer from 0 to 2^53 − 1 throw a `RangeError`; lengths that differ and an argument of the wrong type throw a `TypeError`.

Two reads aggregate one column of a match with no row handed out. They take the column first, then the pattern and the options of the other reads:

```javascript
const bounds = store.matchCodeBounds('o', null, foafAge, null, null);  // { least, greatest }, or null for no row
const { codes, counts, length } = store.matchValueCounts('o', null, foafAge, null, null);

// An exact sum: each distinct integer times its rows.
const ages = dict.valuesOfCodes('int', codes);
let sum = 0n;
for (let i = 0; i < length; i++) sum += ages.values[i] * BigInt(counts[i]);
```

`matchCodeBounds` answers the least and the greatest code, which within one section's `valued` codes are the least and the greatest value: `keep` the match to a section's `valued` range to ask for its `MIN` and `MAX`. `matchValueCounts` answers the distinct codes, ascending, each beside the number of rows holding it; the rows are quads, so a triple in two graphs counts twice unless the pattern binds the graph. A column the pattern binds holds one code, so the match is only counted; a run of rows found by binary search, with nothing left to check and ascending in the column, has its bounds read at its two ends; any other bounds take a pass over that column alone. Without code-addressable rows both throw an `Error`, never answering `null`.

## Build options

`fromString`, `fromQuads` and `serializeRdf` accept an optional `BuildOptions` object; every field is optional. Quads are always sorted by subject → predicate → object → graph while the columnar array is built — that global order is what gives subject lookups their binary search and what every secondary index routes against. The wasm build sorts in memory (WebAssembly has no filesystem for an out-of-core builder) and takes no builder option.

```javascript
const store = await VortexRdfStore.fromString(data, 'nquads', {
  layout: 'dictionary',                   // 'dictionary' (default) | 'default' | 'typed-object'
  indexes: ['secondary-by-reference'],    // default: []
});
```

**`layout`** — how terms are encoded into columns. `'dictionary'` is the default in every vortex-rdf frontend (JS, Python and the CLI):

| Value | Notes |
| --- | --- |
| `'dictionary'` (default) | Terms replaced by codes into a term dictionary sorted by type and then by value. Most compact and fastest to query; backs the integer `.equals` fast path on lazy quads |
| `'default'` | All four terms as N-Triples strings |
| `'typed-object'` | Object split into kind/value/datatype/language columns |

**`indexes`** — secondary access paths, each costing extra space:

| Value | Notes |
| --- | --- |
| `'secondary-by-reference'` | Sorted predicate/object columns plus row-id back-references, so predicate-only and object-only patterns use a binary search instead of a full scan |
| `'secondary-by-copy'` | Two complete extra copies of the quad columns — one sorted by `(p, o, s, g)`, one by `(o, s, p, g)` — giving predicate- and object-bound patterns (including predicate+object prefix lookups) the same sorted access path subjects have |

## Bytes & files

```javascript
import { VortexRdfStore, serializeRdf, deserializeRdf } from '@vortex-rdf/vortex-rdf-store';

// Store <-> native-container bytes (the `.vortex` file format)
const bytes = await store.toBytes();
const again = await VortexRdfStore.fromBytes(bytes);

// One-shot conversions, without holding a store
const vortex = await serializeRdf(turtleText, 'turtle', { layout: 'dictionary' });
const nquads = await deserializeRdf(vortex, 'nquads');
```

`toBytes` writes the same exchange format the CLI and the Python bindings read, so a buffer can be written to disk as a `.vortex` file or handed across bindings. `fromBytes` trusts its input as any `.vortex` reader does: it takes stored terms as UTF-8 and their offsets as written, unchecked, so open only bytes a trusted writer produced ([file format §10](https://github.com/vortex-rdf/vortex-rdf/blob/main/docs/file-format.md#10-what-a-file-must-satisfy)).

A `VortexRdfStore` is a wasm-side handle: call `free()` when you are done with it, or declare it with `using` (`free` is wired to `Symbol.dispose`); an unfreed store is reclaimed only when its JS wrapper is garbage-collected. Freeing a store does not cut short the reads under way: a `match` stream or a chunk or batch iterable keeps reading the store as it was, and holds its rows until it is done.

## TypeScript

The package ships a hand-written `src/api.d.ts` typed against `@rdfjs/types`, embedded into the wasm-pack output; it is the public surface, checked by `npm run typecheck`.

```typescript
import { VortexRdfStore, type BuildOptions } from '@vortex-rdf/vortex-rdf-store';
import { DataFactory } from 'rdf-data-factory';

const df = new DataFactory();
const options: BuildOptions = { layout: 'dictionary' };
const store = await VortexRdfStore.fromString(data, 'nquads', options);

for (const quad of store.getQuads(null, df.namedNode('http://schema.org/name'), null, null)) {
  console.log(quad.subject.value);
}
```

## Development

The package is built with [wasm-pack](https://rustwasm.github.io/wasm-pack/) targeting `web`; one build (`pkg/web/`) backs both environments. `entry/node.js` and `entry/browser.js` are small hand-written wrappers that differ only in how they supply the `.wasm` bytes to the generated `init()`, and `package.json`'s `exports` map picks one per environment.

```bash
npm run build       # wasm-pack build into pkg/web/ (build:fast skips wasm-opt)
npm test            # vitest suite (requires a build)
npm run typecheck   # tsc over the tests and benchmarks, against the published API
```

Benchmarks live in [bench/](bench/README.md).

## License

MIT
