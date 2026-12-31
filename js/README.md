# Vortex-RDF for JavaScript
[![npm](https://img.shields.io/npm/v/@vortex-rdf/vortex-rdf-store.svg)](https://www.npmjs.com/package/@vortex-rdf/vortex-rdf-store)

Build a [Vortex-RDF](../README.md) store from RDF text, RDF/JS quads or `.vortex` bytes, and query it in Node.js or the browser. A store never changes once it is built.

### Contents

- [Install](#install)
- [Quick start](#quick-start)
- [Loading and saving](#loading-and-saving)
- [Reading quads](#reading-quads)
- [Build options](#build-options)
- [Releasing memory](#releasing-memory)
- [Term codes](#term-codes-low-level)
- [TypeScript](#typescript)
- [Development](#development)

## Install

```bash
npm install @vortex-rdf/vortex-rdf-store
```

The package is an ES module: load it with `import`, not `require`. It uses top-level `await`, which current versions of Vite, Rollup and webpack support without any setup. For webpack before 5.83, set `experiments: { topLevelAwait: true }`.

Without a bundler, serve the whole package folder: the module loads its `.wasm` file from there.

## Quick start

```javascript
import { VortexRdfStore } from '@vortex-rdf/vortex-rdf-store';

const turtle = `
  @prefix ex:   <http://ex.org/> .
  @prefix foaf: <http://xmlns.com/foaf/0.1/> .

  ex:alice foaf:name "Alice" ; 
     foaf:age 42 ; 
     foaf:knows ex:bob .

  ex:bob foaf:name "Bob" ;   
     foaf:age 25 .
`;
const store = await VortexRdfStore.fromString(turtle, 'turtle');

const name = 'http://xmlns.com/foaf/0.1/name';
for (const quad of store.getQuads(null, name)) {
  console.log(quad.subject.value, quad.object.value);
}

// http://ex.org/alice Alice
// http://ex.org/bob Bob
```

All the examples on this page use this store. They cover the main features. For the exact rules of a method, see its description in your editor or in [`api.d.ts`](src/api.d.ts).

## Loading and saving

```mermaid
flowchart LR
    TextIn["RDF text"] -->|"fromString()"| Store["VortexRdfStore"]
    QuadsIn["RDF/JS quads"] -->|"fromQuads()"| Store
    BytesIn[".vortex bytes"] -->|"fromBytes()"| Store
    Store -->|"toRdf()"| TextOut["RDF text"]
    Store -->|"match(), getQuads()"| QuadsOut["RDF/JS quads"]
    Store -->|"toBytes()"| BytesOut[".vortex bytes"]
```

Save a store as a `.vortex` file and open it again in Node.js:

```javascript
import { readFile, writeFile } from 'node:fs/promises';

await writeFile('people.vortex', await store.toBytes());
const reopened = await VortexRdfStore.fromBytes(await readFile('people.vortex'));
```

Or open it in a browser:

```javascript
const response = await fetch('people.vortex');
const bytes = new Uint8Array(await response.arrayBuffer());
const fetched = await VortexRdfStore.fromBytes(bytes);
```

Exchange quads with other RDF/JS libraries, or write RDF text:

```javascript
// From an array or a stream of quads
const copy = await VortexRdfStore.fromQuads(store.getQuads());

const nquads = await store.toRdf('nquads');
```

- **RDF formats:** `ntriples`, `nquads`, `turtle`, `trig`, `n3`, `rdfxml` and `jsonld`.
- **Shortcuts:** `serializeRdf(text, format)` turns RDF text into `.vortex` bytes, and `deserializeRdf(bytes, format)` turns them back into text.
- **Compatible files:** the command line tool and the Python and Java bindings read the same `.vortex` files.
- **Only open bytes you trust.** Their content is [not fully checked](../docs/file-format.md#10-what-a-file-must-satisfy).

## Reading quads

A pattern has four positions: subject, predicate, object and graph, in that order. Give the ones you know, and pass `null` or nothing for the others.

| To match | Pass |
| --- | --- |
| an IRI | the IRI as a string, or an RDF/JS named node |
| a literal, a blank node or the default graph | an RDF/JS term, such as `df.literal('Alice')` |
| anything | `null` |

Here `df` is any RDF/JS data factory, for example the one in [`rdf-data-factory`](https://www.npmjs.com/package/rdf-data-factory).

| Method | Returns |
| --- | --- |
| `countQuads` | the number of matches |
| `getQuads` | an array of quads |
| `match` | an RDF/JS stream of quads, for large results |
| `has(quad)` | whether the store holds this quad |
| `size()` | the number of quads in the store |

The first three accept `limit` and `offset` in a fifth argument:

```javascript
store.size();                                                 // 5
store.countQuads(null, name);                                 // 2

// Is there at least one match?
store.countQuads(null, name, null, null, { limit: 1 }) > 0;   // true

// Skip one match, then take up to 10
store.getQuads(null, name, null, null, { offset: 1, limit: 10 });
```

### Streaming

`match` reads up to 8,192 rows at a time, and only continues when you have used them:

```javascript
for await (const quad of store.match(null, name)) {
  console.log(quad.object.value);
}

// The same with events
store.match(null, name)
  .on('data', (quad) => console.log(quad.object.value))
  .on('error', (error) => console.error(error))
  .on('end', () => console.log('done'));
```

To stop early, leave the loop or call `destroy()` on the stream.

### Working with quads

A quad has a `subject`, `predicate`, `object` and `graph`, as in RDF/JS. Compare quads and terms with `equals`, also with those of other RDF/JS libraries.

Quads look up their terms in the store when you read them. Copying one with `structuredClone` or `{ ...quad }` therefore doesn't work: copy the values you need instead.

### Errors

| Error | Cause |
| --- | --- |
| `TypeError` | an argument of the wrong type, a malformed term or quad, or an unknown format, layout, index or option |
| `RangeError` | a number out of range, such as a negative `limit` |
| `Error` | RDF that doesn't parse, bytes that aren't a store, or a call this store can't answer |

## Build options

`fromString`, `fromQuads` and `serializeRdf` take the same options:

```javascript
const indexed = await VortexRdfStore.fromString(turtle, 'turtle', {
  layout: 'dictionary',
  indexes: ['secondary-by-copy'],
});

indexed.layout();     // 'dictionary'
indexed.indexes();    // ['secondary-by-copy']
```

**Layouts**

| Layout | How terms are stored |
| --- | --- |
| `dictionary` (default) | Each distinct term is stored once, and quads refer to it by number. The most compact and the fastest to query. |
| `default` | Every quad holds its terms as text. |
| `typed-object` | Like `default`, but with the object split into kind, value, datatype and language. |

**Indexes**

Quads are sorted by subject, so finding a subject is always fast. Add an index if you often search by predicate or object alone:

| Index | What it adds |
| --- | --- |
| `secondary-by-reference` | Sorted lists of predicates and objects that point to their quads. |
| `secondary-by-copy` | Two more copies of the quads, sorted by predicate and by object. Usually faster to read, but larger. |

## Releasing memory

A store lives in WebAssembly memory. Call `free()` when you are done with it, or declare it with `using` to free it at the end of the block:

```javascript
{
  using temporary = await VortexRdfStore.fromString(turtle, 'turtle');
  console.log(temporary.size());    // 5
}
```

If you do neither, the memory is only released when JavaScript collects the store as garbage. You can free a store while one of its streams is still open: the stream keeps what it needs until it ends.

## Term codes (low-level)

You don't need this section to read quads. It is for query engines and other programs that work through many matches.

A `dictionary` store gives each distinct term a number, its **code**. Its quads hold only codes. This is what the example store looks like inside:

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

Numbers are faster to compare than text. You can match and join with codes, and decode only the terms you need at the end.

- Codes are sorted by the type of the term, then by its value. That is why 25 comes before 42.
- A code only has a meaning in its own store.
- The other layouts have no codes: `termDict()` returns `undefined` and `matchCodes()` returns `null`.

### Matching with codes

```javascript
const terms = store.termDict();

const knows = terms.encode('<http://xmlns.com/foaf/0.1/knows>');    // 8
terms.decode(knows);                       // '<http://xmlns.com/foaf/0.1/knows>'

const found = store.matchCodes(null, knows);
found.length;                              // 1
terms.decode(found.o[0]);                  // '<http://ex.org/bob>'
```

- Here terms are written as in N-Triples: `<iri>`, `"text"`, `"text"@en` or `"42"^^<datatype>`.
- Patterns accept a code wherever they accept a term.
- A term that isn't in the store gets the code `VortexRdfStore.ABSENT`, which matches nothing.
- `matchCodes` returns one `Float64Array` per position (`s`, `p`, `o` and `g`) and their `length`.
- Free a `TermDict` when you are done with it, like a store.

### Narrowing a match with `keep`

`keep` lists the codes you accept in a position. Use it to let the result of one match narrow the next:

```javascript
// Alice's friends, then the names of those friends
const friends = store.matchCodes('http://ex.org/alice', knows).o;
const [friend] = store.getQuads(null, name, null, null, { keep: { s: friends } });
friend.object.value;    // 'Bob'
```

| Value | Accepts |
| --- | --- |
| a column, or an array such as `[5, 6]` | exactly these codes |
| `{ start: 5, end: 7 }` | the codes from 5 up to, but not including, 7 |

### Large results

`matchCodeChunks` returns the same columns in chunks. Name the columns you need, so the others are not copied:

```javascript
const chunks = store.matchCodeChunks(null, knows, null, null, { columns: ['s', 'o'] });
for (const { s, o, length } of chunks) {
  console.log(length, s, o);
}
```

Each chunk has up to 8,192 rows, which you can change with `batchRows`. Pass an `AbortSignal` as `signal` to be able to stop between two chunks.

### Many patterns at once

Write a pattern as an array, or as an object to add `keep`, `limit` or `offset`:

```javascript
const patterns = [
  [null, name, null, null],
  { s: 'http://ex.org/alice', limit: 10 },
];

store.countQuadsMany(patterns);    // [2, 3]
for (const { length } of store.matchCodesMany(patterns)) {
  console.log(length);             // 2, then 3
}
```

The API calls a pattern written this way a **probe**.

## TypeScript

The package includes its types, based on `@rdfjs/types`:

```typescript
import type { Quad } from '@rdfjs/types';
import type { BuildOptions, Probe } from '@vortex-rdf/vortex-rdf-store';
import { VortexRdfStore } from '@vortex-rdf/vortex-rdf-store';

const options: BuildOptions = { indexes: ['secondary-by-copy'] };
const store = await VortexRdfStore.fromString(turtle, 'turtle', options);

// The RDF/JS stream type has no async iterator, so `for await` needs a cast
for await (const quad of store.match() as unknown as AsyncIterable<Quad>) {
  console.log(quad.subject.value);
}

// A list of patterns needs its type
const patterns: Probe[] = [
  [null, name, null, null],
  { s: 'http://ex.org/alice', limit: 10 },
];
store.countQuadsMany(patterns);
```

## Development

```bash
npm run build        # builds the WebAssembly module into pkg/web/
npm run build:fast   # the same, without optimizing the module
npm test             # runs the tests, after a build
npm run typecheck    # checks the tests and benchmarks against the published types
```

The build uses [wasm-pack](https://rustwasm.github.io/wasm-pack/). Node.js and browsers share one module and differ only in how they load it: see `entry/node.js` and `entry/browser.js`. The public types are written by hand in `src/api.d.ts`.

Benchmarks live in [bench/](bench/README.md).

## License

MIT
