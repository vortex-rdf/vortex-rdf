# Vortex-RDF for JavaScript
[![npm](https://img.shields.io/npm/v/@vortex-rdf/vortex-rdf-store.svg)](https://www.npmjs.com/package/@vortex-rdf/vortex-rdf-store)

Build an immutable [Vortex-RDF](../README.md) store from RDF text,
RDF/JS quads or `.vortex` bytes. Query it in Node.js or a browser using
the same WebAssembly module.

## Install

```bash
npm install @vortex-rdf/vortex-rdf-store
```

Use ES modules (`import`, not `require`). Node.js reads the `.wasm`
file from disk. Browsers fetch it relative to the module URL.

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

const text = '<http://ex/s> <http://ex/p> "o" .';
const store = await VortexRdfStore.fromString(text, 'turtle');
const quads = store.getQuads(null, null, null, null);
const fromArray = await VortexRdfStore.fromQuads(quads);
const fromStream = await VortexRdfStore.fromQuads(Readable.from(quads));
const fromBytes = await VortexRdfStore.fromBytes(await store.toBytes());
```

`fromString` accepts `ntriples`, `nquads`, `turtle`, `trig`, `n3`, `rdfxml`
and `jsonld`, plus `nt`, `nq`, `ttl`, `rdf` and `xml`.
`fromQuads` accepts arrays or RDF/JS streams. A stream error rejects the promise.

`layout()` and `indexes()` report what a store was built with, as the same kebab-case names `BuildOptions` takes (`store.layout()` is `'dictionary'`; `store.indexes()` is an array such as `['secondary-by-reference']`).

### Querying

`match(subject, predicate, object, graph)` immediately returns an RDF/JS
[`Stream<Quad>`](https://rdf.js.org/stream-spec/#source-interface). Pass
an RDF/JS term, a bare IRI string or a [term code](#term-codes-low-level)
to match a value. Use `null`, `undefined` or an RDF/JS `Variable` as a
wildcard. Bare IRIs work in patterns, not inside quads.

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

The stream reads up to 8,192 rows at a time in `getQuads` order. It waits
until you consume the current chunk before reading the next one. A failed
read emits `error`. To receive `end`, consume the stream using `data`
events, `read()` or `for await`.

The stream retains its view even if you call `store.free()`. To release it
early, leave the `for await` loop or call `destroy()` on the stream. The
runtime supports `destroy()` but `@rdfjs/types` does not declare it.

`getQuads` returns an array. `countQuads` counts matches without creating
quad objects. Both calls are synchronous:

```javascript
const quads = store.getQuads(null, myPredicate, null, null);
const n = store.countQuads(null, myPredicate, null, null);
```

`match`, `getQuads` and `countQuads` take an optional fifth argument, `{ keep, offset, limit }`, that narrows the match inside the store before any quad is read: `store.getQuads(null, myPredicate, null, null, { limit: 10 })` reads the match's first ten quads. A window works on every layout; a `keep` selects rows by term code ([Term codes](#term-codes-low-level)).

The returned quads implement the RDF/JS `Quad` and `Term` interfaces.
Dictionary stores decode terms on demand and cache their strings. For two
terms from the same dictionary, `.equals` compares codes directly. You can
also compare with terms from other RDF/JS libraries. Quads are views, not
plain objects: don't use `structuredClone` or rely on enumerating properties.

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

In the default `dictionary` layout, each term has a `u64` code in a
dictionary sorted by type, then by value. Codes therefore compare as the
types and values of their terms do, not as their spellings. JavaScript
represents codes as numbers and rejects values above
`Number.MAX_SAFE_INTEGER` rather than rounding them. `termDict()` returns
an immutable `TermDict` handle, or `undefined` for other layouts:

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

A pattern position takes a code as a plain number, so code-space joins can probe the store without decoding: `store.countQuads(subjectCode, null, null, null)`. A code past the dictionary, or one no quad holds at that position, matches nothing, and a number that is no code (negative, fractional, past 2^53 − 1) throws a `RangeError`. For a term the dictionary lacks, `encode` answers `VortexRdfStore.ABSENT` (`Number.MAX_SAFE_INTEGER`), a code past every dictionary, so its answer can be bound as it is: an absent term matches no quad. A code needs code-addressable rows: without them `getQuads` and `countQuads` throw for a code, `match`'s stream errors, and the code reads below answer `null`.

`matchCodes` is its pattern-matching counterpart: it resolves a pattern to the matched rows' raw term codes — four columnar `Float64Array`s `{ s, p, o, g }` of exact integer codes plus a `length` — without materializing any term strings, and returns `null` under the same conditions `termDict()` returns `undefined`:

```javascript
const cols = store.matchCodes(null, myPredicate, null, null);
if (cols) {
  console.log(cols.length, dict.decode(cols.o[0]));
}
```

`match`/`getQuads` are the supported way to read quads; `matchCodes` is the low-level path for callers that join, count and de-duplicate in code space and decode each distinct term once.

Every read (`match`, `getQuads`, `countQuads`, `matchCodes` and `matchCodeChunks`) takes an optional fifth argument that narrows the match inside the store, before any row is gathered. `keep` keeps, per position, the rows whose code is in a code set — a `Float64Array` (a column `matchCodes` returned, say) or an array of codes — or in a code range, an object `{ start, end }` holding the codes `start <= code < end`. `offset` and `limit` then window the kept rows: a window that cuts rows takes them in the match's order (a `secondary-by-copy` index's for a pattern it serves, else base row order, as for a set of subjects kept of such a pattern that the store locates in its base), while a `limit` that cannot cut a row (no `offset`, and at least the match's row count, or a bound on it, known without reading) returns the match as it is, in the order the call without a limit returns. `countQuads(…, { limit: 1 })` is an existence test. A keep needs code-addressable rows: without them the code reads answer `null` as always, `getQuads` and `countQuads` throw for a keep, and `match`'s stream errors. A window works on every layout:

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
