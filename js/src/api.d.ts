import { Quad, Term, Stream } from '@rdfjs/types';

/**
 * How quad terms are encoded into columns.
 * - 'default': all four terms stored as N-Triples strings.
 * - 'typed-object': the object is split into kind/value/datatype/language columns.
 * - 'dictionary': every term is replaced by a code (a u64, handed to JS as a
 *   number) into a global sorted term dictionary. Added quads live in an in-memory string tail until the store
 *   is serialized or compacted.
 *
 * These kebab-case names are the canonical vocabulary shared by every
 * vortex-rdf frontend; `layout()` reports them.
 */
export type LayoutStrategy = 'default' | 'typed-object' | 'dictionary';

/**
 * Secondary indexes embedded alongside the primary quad columns.
 * 'secondary-by-reference' adds sorted predicate/object columns plus row-id
 * back-references, letting predicate-only and object-only patterns use a
 * binary search instead of a full scan.
 * 'secondary-by-copy' embeds two complete extra copies of the quad columns —
 * one sorted by (p, o, s, g), one by (o, s, p, g) — so predicate- and
 * object-bound patterns (including predicate+object prefix lookups) get the
 * same sorted access path subjects have.
 */
export type IndexType = 'secondary-by-reference' | 'secondary-by-copy';

/**
 * RDF syntaxes accepted for parsing and emitted for serialization. Any other
 * name rejects with `Invalid input: unknown RDF format …`, which lists these.
 */
export type RdfFormatName =
    | 'nt' | 'ntriples'
    | 'nq' | 'nquads'
    | 'ttl' | 'turtle'
    | 'trig'
    | 'n3'
    | 'rdf' | 'rdfxml' | 'xml'
    | 'jsonld';

/**
 * Build-time configuration. Any omitted field keeps its default.
 *
 * Quads are always sorted by subject -> predicate -> object -> graph as the
 * columnar array is built, which is what gives `match` its binary-search
 * lookups.
 */
export interface BuildOptions {
    /**
     * Column layout. Defaults to `'dictionary'`, the single default shared by
     * every vortex-rdf frontend (JS, Python and the CLI).
     * @default 'dictionary'
     */
    layout?: LayoutStrategy;
    /** @default [] */
    indexes?: IndexType[];
}

/**
 * The term codes a read keeps at one position: a code set (an array or a
 * `Float64Array` of codes, whatever its length; what a `matchCodes` column
 * holds) or a code range (`{ start, end }`, the half-open codes
 * `start <= code < end`). A code is an integer from 0 to
 * `Number.MAX_SAFE_INTEGER`, and a range's `end` may be one past it, so
 * `{ start: VortexRdfStore.ABSENT, end: VortexRdfStore.ABSENT + 1 }` holds
 * `ABSENT` as `[VortexRdfStore.ABSENT]` does.
 */
export type CodeSelection = Float64Array | number[] | { start: number; end: number };

/**
 * The term codes a read keeps, per position, applied inside the store
 * before any row is gathered. A keep needs code-addressable rows: on a store
 * without them, a read with a keep throws (`match`'s stream errors), and
 * `matchCodes` answers `null` as always.
 */
export type CodeKeep = {
    s?: CodeSelection;
    p?: CodeSelection;
    o?: CodeSelection;
    g?: CodeSelection;
};

/**
 * How every read of a pattern (`match`, `getQuads`, `countQuads`,
 * `matchCodes`, `matchCodeChunks`) narrows its match: `keep` first, then a
 * window of the kept rows. A window that cuts rows takes them in the
 * match's order: a `secondary-by-copy` index's for a pattern it serves, else
 * base row order, as for a set of subjects kept of such a pattern that the
 * store locates in its base. A `limit` that cannot cut a row (no `offset`,
 * and at least the match's row count, or a bound on it, known without
 * reading) leaves the match as it is, read in the order the read without a
 * limit reads it. A
 * value of the wrong type or an unknown key throws a `TypeError`, a number
 * outside its range a `RangeError`.
 */
export interface ReadOptions {
    /** The codes to keep per position. */
    keep?: CodeKeep;
    /** The most rows to read; a count stops once this many are known to exist. */
    limit?: number;
    /** The rows to skip first. @default 0 */
    offset?: number;
}

/** `ReadOptions` plus the shape of `matchCodeChunks`'s chunks. */
export interface ChunkOptions extends ReadOptions {
    /** The columns each chunk holds, by name; at least one. @default ['s', 'p', 'o', 'g'] */
    columns?: ('s' | 'p' | 'o' | 'g')[];
    /** The most rows a chunk holds; at least 1. @default 8192 */
    batchRows?: number;
    /** Once aborted, the next `next()` throws its `reason`, ending the iteration; aborted before the call, the call throws it and resolves nothing. */
    signal?: AbortSignal;
}

/** A match's term codes: one `Float64Array` of exact integer codes per position, each `length` long. */
export interface CodeColumns {
    s: Float64Array;
    p: Float64Array;
    o: Float64Array;
    g: Float64Array;
    length: number;
}

/** One chunk of `matchCodeChunks`: a `Float64Array` copy of each requested column, each `length` long; the others are not set. */
export interface CodeChunk {
    s?: Float64Array;
    p?: Float64Array;
    o?: Float64Array;
    g?: Float64Array;
    length: number;
}

/**
 * A pattern position: a wildcard (`null`, `undefined` or an RDF/JS
 * `Variable`), an RDF/JS term of the position's kind, a bare string (a
 * NamedNode IRI), or a number, the code of the term there in the store's
 * term dictionary (`TermDict.encode`, or a `matchCodes` column).
 */
export type PatternTerm = Term | string | number | null;

/**
 * One probe of `matchCodesMany` or `countQuadsMany`: a pattern as an array
 * `[s, p, o, g]`, or an object whose `s`, `p`, `o`, `g` are its pattern
 * positions (absent ones wildcards) and whose `keep`, `limit` and `offset`
 * narrow it as `ReadOptions` do. Any other key throws.
 */
export type Probe =
    | [PatternTerm, PatternTerm, PatternTerm, PatternTerm]
    | {
        s?: PatternTerm;
        p?: PatternTerm;
        o?: PatternTerm;
        g?: PatternTerm;
        keep?: CodeKeep;
        limit?: number;
        offset?: number;
    };

/**
 * A wasm-side store handle. Every method that fails rejects (or, for the
 * synchronous read family, throws): with a `TypeError` for an argument of
 * the wrong kind or shape (a term, quad, option or code of the wrong type,
 * or a name or spelling the Rust core refuses, `Invalid input: …`), with a
 * `RangeError` for a number outside its argument's range (a term code, a
 * row count), and with an `Error` for what the store cannot do.
 *
 * The read family — `match`, `getQuads`, `countQuads`, `countQuadsMany`,
 * `matchCodes`, `matchCodeChunks`, `matchCodesMany`, `size` and `has` — is
 * synchronous: no read path performs I/O, so there is nothing to await. The
 * builders, mutations and serializers return promises.
 *
 * A pattern position (`PatternTerm`) is a wildcard when it is
 * `null`/`undefined` or an RDF/JS `Variable` term; a number is the code of the
 * term there, and a code no quad holds there, or past the dictionary (as
 * `VortexRdfStore.ABSENT` is, `TermDict.encode`'s code for a term the store
 * lacks), matches nothing; a bare string is read as a NamedNode IRI; any other
 * value that is not a valid term of that position's kind throws
 * `Invalid <position> term`.
 * A code needs code-addressable rows (Dictionary layout, no pending appends):
 * on a store without them a read with one throws, `match`'s stream errors,
 * and the code reads (`matchCodes`, `matchCodeChunks`, `matchCodesMany`)
 * answer `null` as always.
 *
 * A quad given to `has`, `addQuad`, `addQuads`, `deleteQuad` or `fromQuads`
 * holds RDF/JS term objects only: a bare string is a NamedNode in a pattern,
 * never in a quad. All five validate a quad's terms by one rule, and a quad is
 * malformed (`Invalid quad object`) when a term is not of its position's kind
 * or its IRI, blank-node label, language tag or datatype IRI is invalid. A
 * literal is language-tagged when its `language` is non-empty, else typed when
 * its `datatype.value` is, else simple. A literal's `datatype`, when present,
 * is a NamedNode object: a non-object such as a bare IRI string is malformed,
 * in a quad and in a pattern alike. An absent graph is the default graph.
 * `addQuads` and `fromQuads` name a malformed quad by its index in the array
 * (`Invalid quad object at index 70000`), or by its position in a stream.
 */
export class VortexRdfStore {
    /**
     * The code `TermDict.encode` answers for a term the store lacks:
     * `Number.MAX_SAFE_INTEGER` (2^53 - 1), the largest code a number holds
     * exactly, past every dictionary, so at a pattern position or in a keep
     * it matches nothing and `encode`'s answer can be bound as it is.
     */
    static readonly ABSENT: number;
    static empty(): VortexRdfStore;
    /**
     * Open the exchange format `toBytes` writes. Trusts its input as any
     * `.vortex` reader does: stored terms are taken as UTF-8 and their
     * offsets as written, unchecked, so open only bytes a trusted writer
     * produced ([file format §10](https://github.com/vortex-rdf/vortex-rdf/blob/main/docs/file-format.md#10-what-a-file-must-satisfy)).
     */
    static fromBytes(bytes: Uint8Array): Promise<VortexRdfStore>;
    static fromString(input: string, format: RdfFormatName, options?: BuildOptions): Promise<VortexRdfStore>;
    /** `quads` may be an array, or an RDF/JS `Stream<Quad>` (a Node-style event emitter). */
    static fromQuads(quads: Quad[] | Stream<Quad>, options?: BuildOptions): Promise<VortexRdfStore>;

    /**
     * Release the wasm-side store. The handle must not be used afterwards;
     * also wired to `Symbol.dispose`, so `using store = await
     * VortexRdfStore.fromBytes(b)` disposes it automatically. Unfreed stores
     * are reclaimed by a FinalizationRegistry only when the JS wrapper is
     * collected. A read under way, a `match` stream or a chunk or batch
     * iterable, keeps reading the store as it was, and holds its rows until
     * it is done.
     */
    free(): void;
    [Symbol.dispose](): void;
    /** The layout this store's columns are encoded with (canonical kebab-case name). */
    layout(): LayoutStrategy;
    /** The secondary indexes this store was built with (canonical kebab-case names). */
    indexes(): IndexType[];
    /** Number of quads in the store. */
    size(): number;
    /** Whether the quad is in the store. Throws on a malformed quad object (addQuad/deleteQuad reject it). */
    has(quad: Quad): boolean;
    /** Add one quad in place (a quad already present is ignored, per RDF/JS). */
    addQuad(quad: Quad): Promise<void>;
    /**
     * Add many quads in one call: the batch is built into one column set and
     * stored as one value. Use it for bulk inserts instead of repeated addQuad.
     */
    addQuads(quads: Quad[]): Promise<void>;
    deleteQuad(quad: Quad): Promise<void>;
    /**
     * Stream the quads matching a pattern (the RDF/JS `Source.match` contract).
     * Pass `null`/`undefined` for a variable position. Returns **synchronously**
     * an RDF/JS `Stream<Quad>` (`.on('data'|'end'|'error', …)`, `.read()`) of
     * lazy `Quad`s: a term's string is decoded from the columnar data only when
     * its `.value`/`.termType` is read, and never eagerly. The stream is
     * incremental: it hands the match out 8,192 rows at a time, in `getQuads`'
     * order, the next chunk only once the last one's quads are taken (by
     * `data` events, `read()` or `for await`), from the store as it was when
     * `match` was called; each chunk is read when it is handed out, but for a
     * Dictionary store with pending appends, whose match is read whole at the
     * first. `options` narrow the match (`ReadOptions`). A read that fails is
     * the stream's `error` event; leaving a `for await` early releases the
     * stream. `end` arrives once the quads are
     * consumed, through `data` events, `read()` or `for await`, so a stream
     * nobody reads never ends. A stream holds its match, the store as it was
     * when `match` was called, until it is consumed, `destroy()`ed or
     * garbage-collected; `destroy()` is a method of the returned stream
     * object, though `@rdfjs/types`' `Stream` type does not declare it. The
     * stream also implements `Symbol.asyncIterator`, so it can be consumed
     * with `for await` (cast to `AsyncIterable<Quad>` in typed code). An
     * invalid pattern position or option throws synchronously.
     */
    match(subject?: PatternTerm, predicate?: PatternTerm, object?: PatternTerm, graph?: PatternTerm, options?: ReadOptions): Stream<Quad>;
    /**
     * Materialize the quads matching a pattern into an array of lazy `Quad`s —
     * the array-returning counterpart of `match`. Returns synchronously: no
     * read path performs I/O, so there is nothing to await. The returned
     * `Quad`s still decode their term strings lazily on access. `options`
     * narrow the match (`ReadOptions`).
     */
    getQuads(subject?: PatternTerm, predicate?: PatternTerm, object?: PatternTerm, graph?: PatternTerm, options?: ReadOptions): Quad[];
    /**
     * Number of quads matching a pattern — counted from the match's row
     * selection alone, no term string materialized. `options` narrow the
     * match (`ReadOptions`); with a `limit` the count stops once that many
     * rows are known to exist (`limit: 1` is an existence test).
     */
    countQuads(subject?: PatternTerm, predicate?: PatternTerm, object?: PatternTerm, graph?: PatternTerm, options?: ReadOptions): number;
    /**
     * `countQuads` for each probe, in input order, in one call. Every probe
     * is parsed before any is counted, so a malformed one throws first; the
     * first probe that fails throws. Counts on every layout.
     */
    countQuadsMany(probes: Probe[]): number[];
    /**
     * Low-level. Resolve a pattern to the matched rows' raw term codes —
     * `{ s, p, o, g }` as `Float64Array`s plus `length` — with no term strings
     * materialized. Codes are u64 and every one is an exact integer number;
     * a code past `Number.MAX_SAFE_INTEGER` (2^53 - 1) throws rather than
     * rounding. `null` unless the store's rows are code-addressable
     * (Dictionary layout, no pending appends); decode codes through
     * `termDict()`. `options` narrow the match (`ReadOptions`). An invalid
     * pattern position or option throws whether or not the rows are
     * code-addressable.
     */
    matchCodes(subject?: PatternTerm, predicate?: PatternTerm, object?: PatternTerm, graph?: PatternTerm, options?: ReadOptions): CodeColumns | null;
    /**
     * Low-level. `matchCodes` in chunks: an iterable whose items hold at most
     * `options.batchRows` rows (8,192 by default) in `matchCodes`' order, each a
     * `Float64Array` copy of the columns `options.columns` names (all four
     * by default). `null` under the same conditions as `matchCodes`. The
     * call resolves the match, narrowed by `options` (`ReadOptions`); each
     * `next()` reads or gathers one chunk's rows, so stopping the pulls stops
     * the work. The iterable's `return()` (a `for…of` left early) and
     * `[Symbol.dispose]` (`using`) free its wasm handle, as does its end. Once
     * `options.signal` aborts, the next `next()` frees the handle and throws
     * the signal's `reason` (an `AbortError` unless `abort(reason)` gave
     * another), which ends the iteration; a signal already aborted makes the
     * call throw it, once the arguments are checked, without resolving the
     * match. The iterable reads the store as it was
     * when the call was made, freed since or not. `batchRows` below 1, an
     * empty `columns` or an unknown column name throws.
     */
    matchCodeChunks(subject?: PatternTerm, predicate?: PatternTerm, object?: PatternTerm, graph?: PatternTerm, options?: ChunkOptions): (Iterable<CodeChunk> & Disposable) | null;
    /**
     * Low-level. `matchCodes` for each probe: an iterable answering one probe
     * per `next()`, in input order — its `CodeColumns`, or `null` for every
     * probe when the store's rows are not code-addressable, in which case no
     * probe runs. Every probe is parsed before any runs, so a malformed one
     * throws from this call; the first probe that fails throws from its
     * `next()` and ends the iteration. The probes run one per `next()`, on
     * the calling thread. Disposal, `options.signal` (an already aborted one
     * makes the call throw, running no probe) and the store's lifetime work
     * as for `matchCodeChunks`.
     */
    matchCodesMany(probes: Probe[], options?: { signal?: AbortSignal }): Iterable<CodeColumns | null> & Disposable;
    /**
     * Low-level. An immutable handle on this store's term dictionary — the one
     * door to code↔term translation. `undefined` unless the store's rows are
     * code-addressable (Dictionary layout, no pending appends). The handle
     * keeps decoding correctly after the store is mutated or freed: it
     * retains the dictionary its codes address.
     */
    termDict(): TermDict | undefined;
    /** Serialize to Vortex file bytes; read back with `VortexRdfStore.fromBytes` or write to disk as a `.vortex` file. */
    toBytes(): Promise<Uint8Array>;
    /** Serialize the quads to an RDF syntax. */
    toRdf(format: RdfFormatName): Promise<string>;
}

/**
 * An immutable snapshot of a Dictionary-layout store's term dictionary,
 * translating term codes to N-Triples term strings (`<iri>`, `_:blank`,
 * `"lit"@lang`, `"lit"^^<dt>`, or `''` for the default graph) and back.
 * Codes are u64 and cross as numbers, exact up to `Number.MAX_SAFE_INTEGER`
 * (2^53 - 1): never rounded, never wrapped. Obtained with
 * `VortexRdfStore.termDict()`.
 */
export class TermDict {
    /**
     * Decode a term code, or `undefined` when it is out of range. Throws when
     * `code` is no code: a `TypeError` when it is not a number (nothing is
     * coerced, so `null` or `'1'` throws), a `RangeError` when it is not an
     * integer from 0 to `Number.MAX_SAFE_INTEGER`.
     */
    decode(code: number): string | undefined;
    /**
     * Encode a term to its code (inverse of `decode`), or to
     * `VortexRdfStore.ABSENT` when the dictionary lacks the term: a code past
     * every dictionary, so the answer can be bound to a pattern position as
     * it is, where an absent term matches no quad. Tolerant of spelling: an
     * IRI with or without angle brackets, a literal with escape variants, an
     * `xsd:string` typing, an upper-case language tag, or `'default'` /
     * `'[]'` for the default graph all find the stored form's code. Throws a
     * `TypeError` for a malformed term, and an `Error` for a code past
     * `Number.MAX_SAFE_INTEGER`, which no number holds exactly.
     */
    encode(term: string): number;
    /** Release the wasm-side handle (also invoked by `Symbol.dispose`). */
    free(): void;
    [Symbol.dispose](): void;
}

/**
 * The wasm handle under `matchCodeChunks`'s iterable, which pulls it; not
 * used directly. `next()` returns the next chunk, or `undefined` once the
 * match is exhausted.
 */
export class CodeChunks {
    next(): CodeChunk | undefined;
    free(): void;
    [Symbol.dispose](): void;
}

/**
 * The wasm handle under `matchCodesMany`'s iterable, which pulls it; not
 * used directly. `next()` returns the next probe's answer, or `undefined`
 * once every probe has answered.
 */
export class ProbeAnswers {
    next(): CodeColumns | null | undefined;
    free(): void;
    [Symbol.dispose](): void;
}

/**
 * The wasm handle under `match`'s stream, which pulls it; not used directly.
 * `next()` returns the next chunk of at most 8,192 rows, or `undefined` once
 * the match is exhausted.
 */
export class QuadChunks {
    next(): object | undefined;
    free(): void;
    [Symbol.dispose](): void;
}

/**
 * One-shot serialization: RDF text in, native-container bytes out
 * (`VortexRdfStore.fromString(...).toBytes()` without holding a store).
 */
export function serializeRdf(input: string, format: RdfFormatName, options?: BuildOptions): Promise<Uint8Array>;
/**
 * One-shot deserialization: native-container bytes in, RDF text out
 * (`VortexRdfStore.fromBytes(...).toRdf(format)` without holding a store).
 */
export function deserializeRdf(bytes: Uint8Array, format: RdfFormatName): Promise<string>;
