import { Quad, Term, Stream } from '@rdfjs/types';

/**
 * How quad terms are encoded into columns.
 * - 'default': all four terms stored as N-Triples strings.
 * - 'typed-object': the object is split into kind/value/datatype/language columns.
 * - 'dictionary': every term is replaced by a code (a u64, handed to JS as a
 *   number) into a global term dictionary, sorted by type and then by value.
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
 * A half-open range of term codes: `start <= code < end`. A code is an
 * integer from 0 to `Number.MAX_SAFE_INTEGER`, and `end` may be one past it,
 * so `{ start: VortexRdfStore.ABSENT, end: VortexRdfStore.ABSENT + 1 }` holds
 * `ABSENT` as `[VortexRdfStore.ABSENT]` does.
 */
export interface CodeRange {
    start: number;
    end: number;
}

/**
 * The term codes a read keeps at one position: a code set (an array or a
 * `Float64Array` of codes, whatever its length; what a `matchCodes` column
 * holds), a code range, or an array of code ranges, in any order and
 * overlapping or not (what `TermDict.filterRanges` answers). An array holds
 * codes or ranges, not both, and an empty one keeps nothing.
 */
export type CodeSelection = Float64Array | number[] | CodeRange | CodeRange[];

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
 * `matchCodes`, `matchCodeChunks`, `matchCodeBounds`, `matchValueCounts`)
 * narrows its match: `keep` first, then a window of the kept rows. A window
 * that cuts rows takes them in the match's order: a `secondary-by-copy`
 * index's for a pattern it serves, else base row order, as for a set of
 * subjects kept of such a pattern that the store locates in its base. A
 * `limit` that cannot cut a row (no `offset`, and at least the match's row
 * count, or a bound on it, known without reading) leaves the match as it is,
 * read in the order the read without a limit reads it. A value of the wrong
 * type or an unknown key throws a `TypeError`, a number outside its range a
 * `RangeError`.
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
 * The class of a dictionary's terms, by which its codes are ordered first:
 * the default graph's name, a simple string, a language-tagged string, an
 * `xsd:boolean`, a literal of an XSD numeric datatype, an `xsd:date` or
 * `xsd:dateTime` without a timezone (`'temporal'`) or with one
 * (`'temporal-zoned'`), a literal of another datatype, a literal that does
 * not split into a text and a suffix, an IRI, a blank node, or any other
 * spelling.
 */
export type TermClass =
    | 'default-graph'
    | 'string'
    | 'lang-string'
    | 'boolean'
    | 'numeric'
    | 'temporal'
    | 'temporal-zoned'
    | 'datatype'
    | 'malformed'
    | 'iri'
    | 'blank'
    | 'foreign';

/** A column of the values a dictionary holds beside its terms. */
export type ValueColumn =
    | 'boolean'
    | 'int'
    | 'decimal'
    | 'float'
    | 'double'
    | 'number'
    | 'datetime'
    | 'date'
    | 'tz_offset';

/**
 * One section of a dictionary: the terms of one class and one language tag
 * or datatype, whose codes are one range. A plain object, with nothing to
 * free.
 */
export interface TypeSection {
    /** The section's position among the dictionary's sections. */
    index: number;
    /** The class of its terms. */
    termClass: TermClass;
    /** The language tag or the datatype IRI of its terms, as spelled; `''` in a class of one section. */
    label: string;
    /** The column holding its valued terms' values, or `null`. */
    column: ValueColumn | null;
    /** Every column its valued terms fill, `column` first. */
    columns: ValueColumn[];
    /** Its terms' codes. */
    codes: CodeRange;
    /**
     * The codes of the terms the section orders by value: by the number,
     * boolean, date or dateTime in its column (a date with a timezone by its
     * first moment), or, in a section with no column (the strings', with a
     * language tag or without, the IRIs', the blank nodes'), by their text;
     * equal values in spelling order. The default graph's section, the
     * malformed one and the foreign one have none.
     */
    valued: CodeRange;
    /**
     * The codes of its other terms, in spelling order: those with no value
     * its column holds, a string whose escapes do not decode, and every term
     * of the default graph's, the malformed and the foreign section.
     */
    tail: CodeRange;
    /**
     * Whether a valued term of an `xsd:decimal` section has a fraction of
     * more than 15 significant digits, which no double holds exactly.
     */
    hasLongFractions: boolean;
}

/**
 * A SPARQL condition on a term, which `TermDict.filterRanges` decides over
 * term codes: a plain object of a kind, its argument and the string kinds'
 * options, read when it is used. The kinds:
 *
 * - `is_literal`, `is_iri`, `is_blank`, whose `arg` is ignored (`''`, say);
 * - `datatype`, of an IRI with or without angle brackets; `lang`, of a
 *   language tag; `lang_matches`, of a BCP 47 language range, as SPARQL's
 *   `langMatches`;
 * - `num_lt`, `num_le`, `num_gt`, `num_ge`, `num_eq`, `num_ne`, of a numeric
 *   literal's N-Triples spelling or a bare number typed by its syntax (`5` an
 *   integer, `1.5` a decimal, `1e3` a double), compared by value as SPARQL
 *   1.1 compares numbers;
 * - `date_lt`, `date_le`, `date_gt`, `date_ge`, `date_eq`, `date_ne`,
 *   `datetime_lt`, `datetime_le`, `datetime_gt`, `datetime_ge`,
 *   `datetime_eq`, `datetime_ne`, of an `xsd:date` or `xsd:dateTime`
 *   constant, an N-Triples literal of that datatype or its bare lexical form.
 *   Two values that both have a timezone compare as instants, a date by its
 *   first moment, and two that both have none in local time; where only one
 *   has a timezone, every operator is undecided. A value the dictionary does
 *   not hold (a dateTime finer than a microsecond, a date or dateTime out of
 *   the stored range) is undecided, and a constant out of that range leaves
 *   every value undecided. A dateTime constant between two microseconds, as
 *   an engine's `NOW()` can be, leaves a term at either decided only where
 *   both give one verdict. Ordering a literal of another datatype (a date
 *   against a dateTime included) or one whose form its datatype does not
 *   allow fails, and so does `=`, while `!=` leaves both undecided; an
 *   `xsd:dateTimeStamp` is undecided against a dateTime, and an IRI or a
 *   blank node passes `!=` and fails the rest;
 * - the string kinds: `str_prefix`, of the prefix as it is; `contains`,
 *   `strstarts` and `strends`, of the constant's strict N-Triples spelling;
 *   `regex`, of the pattern as written, with its `flags`.
 *
 * A string kind reads a string literal's text, or with `asStr` SPARQL's
 * `STR()` of any term, and with a `case` that text lower- or upper-cased
 * first: `contains` with both is `CONTAINS(LCASE(STR(?x)), c)`. No other kind
 * takes an option.
 */
export interface TermPredicate {
    /** The kind, such as `'num_gt'` or `'regex'`. */
    kind: string;
    /** The kind's argument: a string, a number's spelling included (`'10'`). */
    arg: string;
    /**
     * `regex`'s flags, as SPARQL's `REGEX` takes them: `i`, `s` and `m` apply
     * and any other letter is ignored.
     * @default ''
     */
    flags?: string;
    /** The case a string kind maps its text to before testing it, as SPARQL's `LCASE` and `UCASE` do; none by default. */
    case?: 'lower' | 'upper';
    /**
     * Whether a string kind reads `STR()` of any term rather than a string
     * literal's text.
     * @default false
     */
    asStr?: boolean;
}

/**
 * A predicate's verdicts over a whole dictionary, as two ascending lists of
 * code ranges: every code of a `passed` range passes, the dictionary's order
 * does not decide those of an `undecided` one, and every other code fails.
 */
export interface FilterRanges {
    passed: CodeRange[];
    undecided: CodeRange[];
}

/**
 * The sections of the language tags a language range matches, and those
 * `langMatches` leaves undecided: a tag, or the range, outside ASCII letters,
 * digits and hyphens.
 */
export interface LangSections {
    passed: TypeSection[];
    undecided: TypeSection[];
}

/**
 * The typed array each value column is read into. `int`, `datetime` and
 * `decimal` values are BigInts: they are 64-bit integers (two of them for a
 * decimal), and a number holds an integer exactly only up to 2^53, which a
 * dateTime's microseconds pass in the year 2255.
 */
export interface ValueArrays {
    /** `xsd:boolean`: 1 for true, 0 for false. */
    boolean: Uint8Array;
    /** The XSD integer types: the integer. */
    int: BigInt64Array;
    /**
     * `xsd:decimal`: a signed 128-bit whole number of 10^-`scale`, as two
     * 64-bit words a row, the low one first and the sign in the high one.
     * Row `i`'s is
     * `(values[2 * i + 1] << 64n) | BigInt.asUintN(64, values[2 * i])`.
     */
    decimal: BigInt64Array;
    /** `xsd:float`: the number. */
    float: Float32Array;
    /** `xsd:double`: the number. */
    double: Float64Array;
    /** A literal of any other datatype: the number its text spells. */
    number: Float64Array;
    /**
     * `xsd:dateTime`: microseconds from 1970-01-01T00:00:00, in UTC where the
     * dateTime has a timezone, else in local time.
     */
    datetime: BigInt64Array;
    /** `xsd:date`: days from 1970-01-01, the day as written. */
    date: Int32Array;
    /** The timezone of a date or dateTime that has one: minutes east of UTC. */
    tz_offset: Int16Array;
}

/**
 * The values one value column holds for a list or a range of codes, a row a
 * code. A plain object whose arrays are copies, so there is nothing to free
 * and it outlives the dictionary. The array type of `values`, and whether
 * there are a `precision` and a `scale`, follow from the column.
 */
export type CodeValues<C extends ValueColumn = ValueColumn> = C extends ValueColumn ? {
    /** The column the values are read from. */
    column: C;
    /** The number of rows, one a code. */
    length: number;
    /** The rows' values, 0 at a null row; two elements a row for a decimal, else one. */
    values: ValueArrays[C];
    /** One byte a row, 1 where the row holds a value and 0 where it is null. */
    validity: Uint8Array;
} & (C extends 'decimal' ? {
    /** The most digits an unscaled value has. */
    precision: number;
    /** The digits of a value's fraction: a value is its unscaled integer times 10^-`scale`. */
    scale: number;
} : {}) : never;

/**
 * The values `foldByGroup` and `sumSelections` take, one a row: what
 * `valuesOfCodes` or `valuesOfRange` answers, whose own validity applies, or
 * computed ones in a typed array, read by its class. A `Uint8Array` holds
 * booleans, any byte but 0 true, and a `BigInt64Array` 64-bit integers. A
 * decimal is folded only as the `CodeValues` that holds it: its words in a
 * `BigInt64Array` would be summed as 64-bit integers.
 */
export type FoldValues = CodeValues | Uint8Array | Int16Array | Int32Array | BigInt64Array | Float32Array | Float64Array;

/**
 * The sums of a fold, in the type of its values: a `BigInt64Array` for
 * 64-bit integers and, two 64-bit words a sum as `ValueArrays.decimal` has
 * them, for decimals; a `Float32Array` or a `Float64Array` for floats.
 */
export type FoldSums = BigInt64Array | Float32Array | Float64Array;

/**
 * The partials of each group of a fold (`foldByGroup`): parallel columns, a
 * row a group. A plain object whose arrays are copies, so there is nothing
 * to free.
 */
export interface GroupFold {
    /** The number of groups. */
    length: number;
    /** The rows of each group that hold a value. */
    counts: Float64Array;
    /** The rows of each group that are null. */
    nulls: Float64Array;
    /**
     * The row of each group's least value, the first of equal ones; -1 for a
     * group with no value.
     */
    least: Float64Array;
    /**
     * The row of each group's greatest value, the first of equal ones; -1
     * for a group with no value.
     */
    greatest: Float64Array;
    /**
     * The sum of each group's values, 0 for a group with none; `null` for
     * booleans and for integers of 16 or 32 bits, dates and timezone offsets
     * among them. A float sum adds in row order in the values' own type, so
     * a `Float32Array` sums in 32 bits, rounding at each addition.
     */
    sums: FoldSums | null;
    /**
     * One byte a group, 1 where its exact sum does not fit the type (128
     * bits for a decimal), so that the integer in `sums` is wrapped.
     */
    overflowed: Uint8Array;
    /**
     * The digits of a decimal sum's fraction, those of the values: a sum is
     * its unscaled integer times 10^-`scale`. Set for decimals alone.
     */
    scale?: number;
}

/**
 * The partials of each selection of rows (`sumSelections`): parallel
 * columns, a row a selection. A plain object whose arrays are copies, so
 * there is nothing to free.
 */
export interface SelectionSums {
    /** The number of selections. */
    length: number;
    /** The rows of each selection that hold a value. */
    counts: Float64Array;
    /** The rows of each selection that are null. */
    nulls: Float64Array;
    /**
     * The sum of each selection's values, 0 for one with none, in the types
     * of `GroupFold.sums` and `null` where that is. A float sum adds in the
     * values' own type, in the order the rows are listed, or in row order
     * with `allBut`, rounding at each addition.
     */
    sums: FoldSums | null;
    /**
     * One byte a selection, 1 where its exact sum does not fit the type (128
     * bits for a decimal), so that the integer in `sums` is wrapped.
     */
    overflowed: Uint8Array;
    /**
     * The digits of a decimal sum's fraction, those of the values: a sum is
     * its unscaled integer times 10^-`scale`. Set for decimals alone.
     */
    scale?: number;
}

/**
 * A wasm-side store handle. Every method that fails rejects (or, for the
 * synchronous read family, throws): with a `TypeError` for an argument of
 * the wrong kind or shape (a term, quad, option or code of the wrong type,
 * or a name or spelling the Rust core refuses, `Invalid input: …`), with a
 * `RangeError` for a number outside its argument's range (a term code, a
 * row count), and with an `Error` for what the store cannot do.
 *
 * The read family — `match`, `getQuads`, `countQuads`, `countQuadsMany`,
 * `matchCodes`, `matchCodeChunks`, `matchCodesMany`, `matchCodeBounds`,
 * `matchValueCounts`, `size` and `has` — is synchronous: no read path
 * performs I/O, so there is nothing to await. The builders and serializers
 * return promises. A store never changes once built.
 *
 * A pattern position (`PatternTerm`) is a wildcard when it is
 * `null`/`undefined` or an RDF/JS `Variable` term; a number is the code of the
 * term there, and a code no quad holds there, or past the dictionary (as
 * `VortexRdfStore.ABSENT` is, `TermDict.encode`'s code for a term the store
 * lacks), matches nothing; a bare string is read as a NamedNode IRI; any other
 * value that is not a valid term of that position's kind throws
 * `Invalid <position> term`.
 * A code needs code-addressable rows (the Dictionary layout): on a store
 * without them a read with one throws, `match`'s stream errors,
 * and the code reads (`matchCodes`, `matchCodeChunks`, `matchCodesMany`)
 * answer `null` as always. `matchCodeBounds` and `matchValueCounts` throw on
 * such a store whatever the pattern: a `null` bound says that no row
 * matches.
 *
 * A quad given to `has` or `fromQuads` holds RDF/JS term objects only: a
 * bare string is a NamedNode in a pattern, never in a quad. Both validate a
 * quad's terms by one rule, and a quad is
 * malformed (`Invalid quad object`) when a term is not of its position's kind
 * or its IRI, blank-node label, language tag or datatype IRI is invalid. A
 * literal is language-tagged when its `language` is non-empty, else typed when
 * its `datatype.value` is, else simple. A literal's `datatype`, when present,
 * is a NamedNode object: a non-object such as a bare IRI string is malformed,
 * in a quad and in a pattern alike. An absent graph is the default graph.
 * `fromQuads` names a malformed quad by its index in the array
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
    /** Whether the quad is in the store. Throws on a malformed quad object. */
    has(quad: Quad): boolean;
    /**
     * Stream the quads matching a pattern (the RDF/JS `Source.match` contract).
     * Pass `null`/`undefined` for a variable position. Returns **synchronously**
     * an RDF/JS `Stream<Quad>` (`.on('data'|'end'|'error', …)`, `.read()`) of
     * lazy `Quad`s: a term's string is decoded from the columnar data only when
     * its `.value`/`.termType` is read, and never eagerly. The stream is
     * incremental: it hands the match out 8,192 rows at a time, in `getQuads`'
     * order, the next chunk only once the last one's quads are taken (by
     * `data` events, `read()` or `for await`), from the store as it was when
     * `match` was called; each chunk is read when it is handed out.
     * `options` narrow the match (`ReadOptions`). A read that fails is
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
     * (Dictionary layout); decode codes through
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
     * Low-level. The least and the greatest code `column` holds over the
     * rows matching a pattern, or `null` where no row matches: those of the
     * column `matchCodes` answers, `options` narrowing the match alike
     * (`ReadOptions`). Codes rank the terms by type and then by value, so
     * within one section's `valued` codes they are the least and the
     * greatest value. A column the pattern binds holds one code, so the
     * match is only counted, as far as its first row; a run of rows found by
     * binary search, with nothing left to check and ascending in the column,
     * is read at its two ends; any other match, such as a run with a keep or
     * a check left, takes a pass over the column. Throws a `TypeError` for
     * an unknown column, and an `Error`, never `null`, on a store whose rows
     * are not code-addressable (any layout but Dictionary).
     */
    matchCodeBounds(column: 's' | 'p' | 'o' | 'g', subject?: PatternTerm, predicate?: PatternTerm, object?: PatternTerm, graph?: PatternTerm, options?: ReadOptions): { least: number; greatest: number } | null;
    /**
     * Low-level. The distinct codes `column` holds over the rows matching a
     * pattern, ascending, each beside the number of rows holding it, `length`
     * of them: none where no row matches. The rows are quads, so a triple in
     * two graphs counts twice unless the pattern binds the graph, and an
     * integer or decimal sum over the column is each code's value times its
     * count, added up. A column the pattern binds holds one code, so the
     * match is only counted; a sorted run with nothing left to check that
     * ascends in the column and holds many rows a code is read at the
     * boundaries between its codes, a search a code; any other match takes a
     * pass over the column, in memory that follows the distinct codes. Takes
     * and refuses what `matchCodeBounds` does.
     */
    matchValueCounts(column: 's' | 'p' | 'o' | 'g', subject?: PatternTerm, predicate?: PatternTerm, object?: PatternTerm, graph?: PatternTerm, options?: ReadOptions): { codes: Float64Array; counts: Float64Array; length: number };
    /**
     * Low-level. An immutable handle on this store's term dictionary — the one
     * door to code↔term translation. `undefined` unless the store's rows are
     * code-addressable (Dictionary layout). The handle keeps decoding
     * correctly after the store is freed: it retains the dictionary its codes
     * address.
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
    /**
     * The dictionary's sections, in code order: its codes rank the terms by
     * class, then by language tag or datatype, and inside a section by value
     * or by text, so which codes are of which type is read with no term
     * decoded.
     */
    sections(): TypeSection[];
    /**
     * The section holding `code`, or `undefined` for a code past the
     * dictionary. Throws for what is no code, as `decode` does.
     */
    sectionOfCode(code: number): TypeSection | undefined;
    /**
     * The section of the class `termClass` labelled `label`: a language tag
     * or a datatype IRI (no angle brackets) as spelled, or `''` in a class of
     * one section. `undefined` where the dictionary has no such section; an
     * unknown class throws a `TypeError`.
     */
    findSection(termClass: TermClass, label: string): TypeSection | undefined;
    /**
     * The sections of the class `termClass`, in code order: none for a class
     * no term has. An unknown class throws a `TypeError`.
     */
    sectionsOfClass(termClass: TermClass): TypeSection[];
    /**
     * The sections of the language tags SPARQL's `langMatches` matches
     * against the language range `range` (`'en'`, `'*'`), and those it leaves
     * undecided.
     */
    langRange(range: string): LangSections;
    /**
     * The code ranges a predicate passes and those it leaves undecided over
     * the whole dictionary, read off the order of its codes with no term
     * decoded. An array of predicates is their conjunction, such as the two
     * bounds of a range. `passed` goes into a `keep` as it is, an empty list
     * keeping nothing. An undecided code is one whose term or value has to be
     * read, or that a full SPARQL engine must judge: decode the undecided
     * codes your rows hold and test their terms. An unknown kind, an argument
     * the kind cannot read, an option it does not take, an unknown key, a
     * value of the wrong type and an empty array each throw a `TypeError`.
     */
    filterRanges(predicate: TermPredicate | TermPredicate[]): FilterRanges;
    /**
     * The values `column` holds for `codes`, a row a code in the list's
     * order, with no term decoded; the codes may come in any order and
     * repeat. A row is null where its code's term has no value in the column:
     * a term of another type, or one whose text spells no value the column
     * holds. A column the dictionary holds no value of is null at every row.
     * Throws a `TypeError` for an unknown column, a code outside the
     * dictionary (`VortexRdfStore.ABSENT` included) and codes of another
     * shape or type, and a `RangeError` for a number that is no code.
     */
    valuesOfCodes<C extends ValueColumn>(column: C, codes: Float64Array | number[]): CodeValues<C>;
    /**
     * The values `column` holds for a range of codes, a row for every code of
     * the range in ascending order, null as in `valuesOfCodes`. Over a
     * section's `valued` codes every row of the section's column is set and
     * none descends, but for the days of dates with a timezone, which are
     * ordered by their first moments (`date * 1440 - tz_offset`, in minutes).
     * An empty range has no row. Throws as `valuesOfCodes` does, and a
     * `TypeError` for a range that is reversed or reaches outside the
     * dictionary.
     */
    valuesOfRange<C extends ValueColumn>(column: C, codes: CodeRange): CodeValues<C>;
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

/**
 * Number the rows of equally long key columns of codes by group: two rows
 * share a group where their codes are equal in every column, adjacent or
 * not. Groups are numbered from 0 as first seen: `ids` holds each row's
 * group, and `firstRows` each group's first row, where the key columns hold
 * its key. With no column there is no row and no group. Throws a `TypeError`
 * for columns that differ in length or are no lists of codes, and a
 * `RangeError` for a number that is no code.
 */
export function groupIds(columns: (Float64Array | number[])[]): { ids: Float64Array; firstRows: Float64Array };
/**
 * Fold `values` by group: each group's count of values and of nulls, the
 * rows of its least and its greatest value, and its sum. `groupIds` holds
 * each row's group, below `groups`, as the function `groupIds` numbers them;
 * every group has a row in the answer, those no row is in too. An integer
 * sum wraps where it does not fit its type, which `overflowed` tells. The
 * answers are partials: promoting one datatype to another, dividing an
 * average, and what an unbound operand does to its group stay with the
 * caller.
 *
 * A row is null where its validity is 0 or its value is NaN; it counts as a
 * null and nowhere else. `validity` is one byte a row, 0 at a null, and
 * without one every row of a typed array holds a value; a `CodeValues` has
 * its own.
 *
 * Throws a `RangeError` for a group id not below `groups`, for more groups
 * than the memory to fold them in can be reserved for, and for a group id or
 * a `groups` that is no integer from 0 to `Number.MAX_SAFE_INTEGER`; and a
 * `TypeError` for a validity or group ids that are not one a value, a
 * `validity` beside a `CodeValues`, and an argument of the wrong type.
 */
export function foldByGroup(values: FoldValues, groupIds: Float64Array | number[], groups: number, validity?: Uint8Array): GroupFold;
/**
 * The count of values and of nulls and the sum of `values` over selections
 * of rows, which may overlap. Selection `i` lists the rows
 * `rows[offsets[i]]` to `rows[offsets[i + 1]]`, exclusive, so `n` selections
 * have `n + 1` offsets, from 0 to the number of listed rows. It is those
 * rows, in any order, each added as often as it is listed; or, with
 * `allBut`, every row but those, which then strictly ascend within the list
 * (each is above the one before it, so none is listed twice). What is null
 * and what a `validity` is, is as in `foldByGroup`.
 *
 * A selection costs its listed rows. With `allBut` that holds for all values
 * but floats after one pass over them; a float selection also adds the rows
 * it keeps, side by side with others where that takes less time. One pass
 * over the values then serves up to 32 selections of 32-bit floats, or 16 of
 * 64-bit ones.
 *
 * Throws a `RangeError` for a listed row the values do not have, for more
 * selections than the memory to sum them in can be reserved for, and for a
 * row or an offset that is no integer from 0 to `Number.MAX_SAFE_INTEGER`;
 * and a `TypeError` for offsets that do not cut `rows` into lists, a list
 * that does not strictly ascend with `allBut`, a validity that is not one a
 * value, a `validity` beside a `CodeValues`, an unknown option and an
 * argument of the wrong type.
 */
export function sumSelections(values: FoldValues, rows: Float64Array | number[], offsets: Float64Array | number[], options?: { allBut?: boolean; validity?: Uint8Array }): SelectionSums;
