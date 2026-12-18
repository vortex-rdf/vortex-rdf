// Shared infrastructure for every multi-process bench instrument here: the
// comparative orchestrator (compare.bench.ts), its per-adapter worker
// (compare.worker.ts), and the dictionary-memory worker (dict-memory.worker.ts,
// which takes the dataset generator, the Vortex adapters and the memory probes).
//
// PURITY CONTRACT: each of those runs in its own child process and imports this
// file independently, so it must be pure/deterministic given the same env vars —
// no shared in-memory state crosses the process boundary, and every knob is an
// env var read here, never a value passed between processes.
//
// codspeed.bench.ts deliberately does NOT import this file: the store libraries
// loaded below would put a foreign multi-MB wasm module into its Valgrind-
// instrumented process. The pure halves live elsewhere and are re-exported
// here so the workers keep their single import: generic helpers in ./util.ts,
// the dataset-generation layer in ./datasets.ts (both importable by
// codspeed.bench.ts).

import type { BenchOptions, Bench } from 'tinybench';
import type { Quad } from '@rdfjs/types';
import { existsSync, readFileSync } from 'node:fs';
import { fileURLToPath } from 'node:url';
import { dirname, resolve } from 'node:path';

import { VortexRdfStore, vortexCounter, vortexWasm, type BuildOptions } from './vortex.js';
import {
    fmtNs, consumeQuads, consumeStream, consumeStrings, errorText, settleRounds, wasmCounter,
    type JsMemoryRun, type WasmCounter,
} from './util.js';
import { df, moduli, type Pat } from './datasets.js';
import {
    RdfStore,
    RdfStoreIndexNestedMapQuoted,
    TermDictionaryQuotedIndexed,
    TermDictionaryNumberRecordFullTerms,
} from 'rdf-stores';
import type { Store as OxiStore } from './oxigraph-pkg/web.js';

export * from './datasets.js';

/** js/bench, beside which the bench's own wasm builds sit (oxigraph-pkg,
 *  hdt-pkg). */
const here = dirname(fileURLToPath(import.meta.url));

// ─── Config (env-tunable) ────────────────────────────────────────────────────
//
// BENCH_SIZE sets the row count (default 2^20, ~630k distinct terms) — the same
// env name the Rust suites read; BENCH_DIM=d is cube shorthand (d³ rows) for
// quick pilots and loses to an explicit BENCH_SIZE.
const dim = Number(process.env.BENCH_DIM ?? 0);
/** One dataset for the whole run: every store whose model has graphs builds
 *  from it and answers every pattern on it, and one whose model does not (hdt)
 *  reads the same rows with the graph dropped. */
export const N_TRIPLES = Number(process.env.BENCH_SIZE ?? 0) || (dim > 0 ? dim ** 3 : 1_048_576);
/** Named graphs in that dataset, before the generator's coprimality nudge.
 *  Matches the Rust suite's `WANT_GRAPHS` and the Python suite's
 *  BENCH_GRAPHS_QUADS, so all three tabs describe the same shape. */
export const GRAPHS = Number(process.env.BENCH_GRAPHS_QUADS ?? 8);
export const MUT_BATCH = Number(process.env.MUT_BATCH ?? 10_000); // add/delete batch, independent of scale

// The dataset-generation layer (genDataset and friends, the probe patterns,
// and the dense-cube generators) lives in ./datasets.ts — pure, so the
// instrumented CodSpeed suite can import it too — and is re-exported above.

// ─── Adapter interface ───────────────────────────────────────────────────────

/** How a store is obtained, the vocabulary every tab's memory entries share:
 *  mapped from a file, loaded from a file into memory, built from the triples,
 *  or opened from an on-disk database. */
export type Obtained = 'mapped' | 'loaded' | 'built' | 'opened';

export interface StoreAdapter<H = unknown> {
    slug: string; // dashboard id segment
    label: string; // display name
    /** How `build` obtains the store the timed cells and the memory runs'
     *  peak use. */
    obtained: Obtained;
    /** Load the library's wasm module, untimed; the worker calls it before
     *  any phase, so no timed build pays its compile. */
    init?(): Promise<void>;
    /** The live-byte counter of the library's wasm module, which the memory
     *  runs read beside the JS heap. Absent for a pure-JS library, whose
     *  memory is all JS heap. */
    counter?(): Promise<WasmCounter>;
    /** A read that collects its whole result (oxigraph's `match()` returns an
     *  array): the rows it matched, and the result itself, which the memory
     *  run keeps reachable until it has read the live bytes. A streaming
     *  read's `countMatch` keeps nothing past its end. */
    matchHeld?(h: H, p: Pat): { rows: number; result: unknown };
    build(quads: Quad[]): Promise<H> | H; // ingest (idiomatic bulk API per lib)
    newEmpty(): Promise<H> | H; // empty store (add phase)
    addAll(h: H, quads: Quad[]): Promise<void> | void; // per-quad add loop
    deleteAll(h: H, quads: Quad[]): Promise<void> | void; // per-quad delete loop
    countMatch(h: H, p: Pat): Promise<number> | number; // count by consuming — every result term is read (consumeStream, consumeQuads)
    /** Resolve the pattern and return only the match count — no term value is
     *  read. Each store's cheapest correct count path (a count API where one
     *  exists, the result set's length otherwise): the COUNT/ASK shape. */
    countOnly(h: H, p: Pat): Promise<number> | number;
    // Cold-regime pair, optional: `snapshot` serializes a built store once
    // (untimed) and `open` adopts that snapshot into a fresh handle, which the
    // cold query phase does per iteration. Only the stores with a persistent
    // form implement them — an in-memory library has no artifact to reopen, so
    // its "cold" would be a full re-parse of the source and would compare
    // seconds against microseconds. Adapters without the pair are simply
    // absent from the cold rows.
    snapshot?(h: H): Promise<unknown>;
    open?(snapshot: unknown): Promise<H>;
    // Operations a store cannot perform in this environment, as opposed to slow
    // ones. When set, the worker emits explained `unsupported` cells instead of
    // timing anything: `ingestUnsupported` covers build-from-quads (hdt's wasm
    // surface is read-only — `build` opens a pre-built artifact instead),
    // `quadsUnsupported` covers the named-graph dataset (the HDT model has no
    // graphs), and `mutationUnsupported` covers add/delete (an HDT file never
    // changes once built; Vortex's own cells are in VORTEX_MUTATION_UNSUPPORTED). Same vocabulary as
    // the Rust and Python tabs' unsupported rows.
    ingestUnsupported?: string;
    quadsUnsupported?: string;
    mutationUnsupported?: string;
    // Both Vortex and oxigraph (the bench's own build of its JS binding,
    // bench/oxigraph-pkg) are wasm-bindgen: `.free()` deterministically drops
    // the WASM-side allocation. The generated FinalizationRegistry is a fallback
    // only — V8 has no visibility into WASM linear-memory pressure, so it can defer
    // running finalizers arbitrarily long, letting dozens of multi-million-quad
    // stores queue up unfreed. Every store this bench builds must be disposed as
    // soon as its measurement is done, not left to GC.
    dispose?(h: H): void;
}

// Disposal alone isn't enough for the pure-JS adapters (rdf-stores): a full-size store
// there is a large, long-lived Map-of-Maps graph, and merely dropping the reference
// only makes it *eligible* for GC — V8's generational collector has no obligation to
// actually reclaim it before the next multi-hundred-MB allocation piles on top. Run
// with `--expose-gc` (wired into every worker spawn) and force a collection at every
// isolation point, for every adapter, wasm-backed or not.
// Disposal is best-effort: a store that trapped mid-query can leave its wasm
// value borrowed, so `free()` itself throws ("attempted to take ownership of a
// Rust value while it was borrowed"). That is cleanup of an already-failed
// measurement — letting it propagate would discard every row the adapter had
// successfully produced, which is exactly backwards. The collection below still
// runs, and the process exits shortly after regardless.
export function reclaim(a: StoreAdapter, h: unknown): void {
    try {
        a.dispose?.(h);
    } catch (e) {
        console.error(`  !! ${a.label}: dispose failed (${errorText(e)})`);
    }
    global.gc?.();
}

// Vortex: one adapter per curated build variant. The Dictionary rows are the
// cross-library comparison (see COMPARE_VARIANTS); the Default rows exist for
// dict-memory.bench.ts, which sweeps them to isolate what is *not* the dictionary.
export const VORTEX_VARIANTS: { slug: string; label: string; options: BuildOptions }[] = [
    { slug: 'vortex_dict', label: 'Vortex Dict', options: { layout: 'dictionary' } },
    { slug: 'vortex_dict_byref', label: 'Vortex Dict+ByRef', options: { layout: 'dictionary', indexes: ['secondary-by-reference'] } },
    { slug: 'vortex_dict_bycopy', label: 'Vortex Dict+ByCopy', options: { layout: 'dictionary', indexes: ['secondary-by-copy'] } },
    { slug: 'vortex_default', label: 'Vortex Default', options: { layout: 'default' } },
    { slug: 'vortex_default_byref', label: 'Vortex Default+ByRef', options: { layout: 'default', indexes: ['secondary-by-reference'] } },
    { slug: 'vortex_default_bycopy', label: 'Vortex Default+ByCopy', options: { layout: 'default', indexes: ['secondary-by-copy'] } },
];

// Result sets are counted by consuming them — `consumeStream` / `consumeQuads` /
// `consumeStrings` in util.ts read every term value, so materialization is measured work on
// every store.

export function vortexAdapter(variant: { slug: string; label: string; options: BuildOptions }): StoreAdapter<VortexRdfStore> {
    return {
        slug: variant.slug,
        label: variant.label,
        obtained: 'built',
        counter: async () => vortexCounter(),
        build: (quads) => VortexRdfStore.fromQuads(quads, variant.options),
        newEmpty: () => { throw new Error('vortex-rdf stores are immutable'); },
        addAll: () => { throw new Error('vortex-rdf stores are immutable'); },
        deleteAll: () => { throw new Error('vortex-rdf stores are immutable'); },
        countMatch: (h, p) => consumeStream(h.match(p.s, p.p, p.o, p.g)),
        countOnly: (h, p) => h.countQuads(p.s, p.p, p.o, p.g),
        snapshot: (h) => h.toBytes(),
        open: (bytes) => VortexRdfStore.fromBytes(bytes as Uint8Array),
        dispose: (h) => h.free(),
    };
}

function newRdfStore(kind: 'default' | 'single'): RdfStore {
    if (kind === 'default') return RdfStore.createDefault();
    // Single GSPO index — the same constructors createDefault uses, one combination.
    // `createDefault` is rdf-stores's only factory and always wires in quoted-triple
    // (RDF-star) support (RdfStoreIndexNestedMapQuoted / TermDictionaryQuotedIndexed) —
    // there's no leaner non-quoted construction path in the library, so mirroring that
    // exact choice here keeps this an apples-to-apples comparison with what real
    // rdf-stores callers get.
    // Pin <number> (as createDefault does) so Q resolves to Quad, not BaseQuad.
    return new RdfStore<number>({
        indexCombinations: [['graph', 'subject', 'predicate', 'object']],
        indexConstructor: (o) => new RdfStoreIndexNestedMapQuoted(o),
        dictionary: new TermDictionaryQuotedIndexed(new TermDictionaryNumberRecordFullTerms()),
        dataFactory: df,
    });
}

export function rdfStoresAdapter(kind: 'default' | 'single', label: string): StoreAdapter<RdfStore> {
    return {
        slug: kind === 'default' ? 'rdfstores_default' : 'rdfstores_single',
        label,
        // No counter: a pure-JS store's memory is all JS heap.
        obtained: 'built',
        build: (quads) => { const s = newRdfStore(kind); for (const q of quads) s.addQuad(q); return s; },
        newEmpty: () => newRdfStore(kind),
        addAll: (h, quads) => { for (const q of quads) h.addQuad(q); },
        deleteAll: (h, quads) => { for (const q of quads) h.removeQuad(q); },
        countMatch: (h, p) => consumeStream(h.match(p.s, p.p, p.o, p.g)),
        countOnly: (h, p) => h.countQuads(p.s, p.p, p.o, p.g),
    };
}

// ─── oxigraph (wasm) ─────────────────────────────────────────────────────────
//
// oxigraph's official JS binding, though not its npm package, which has no
// counter: the bench's own build of the binding, from oxigraph's GitHub source
// at the version the Rust comparison pins (bench-compare/Cargo.lock), with the
// bench's live-byte counter patched in. `npm run build:oxigraph-wasm` →
// bench/oxigraph-pkg (see bench/oxigraph-wasm/build.sh); compare.bench.ts
// checks the build's version against the pin before anything runs.

type Oxigraph = {
    mod: typeof import('./oxigraph-pkg/web.js');
    wasm: import('./oxigraph-pkg/web.js').InitOutput;
};
let oxigraphLoad: Promise<Oxigraph> | undefined;
/** The module once loaded, which the adapter's constructors read. */
let oxigraph: Oxigraph | undefined;

/** oxigraph's module and the exports of its wasm instance, loaded once, the
 *  way hdtMod loads hdt's. */
export function loadOxigraph(): Promise<Oxigraph> {
    oxigraphLoad ??= (async () => {
        const mod = await import('./oxigraph-pkg/web.js');
        const wasm = await mod.default({ module_or_path: readFileSync(resolve(here, 'oxigraph-pkg/web_bg.wasm')) });
        oxigraph = { mod, wasm };
        return oxigraph;
    })();
    return oxigraphLoad;
}

/** A Store from the loaded module, built from `quads` if given. Synchronous,
 *  so the adapter's timed build and newEmpty stay a bare constructor call. */
function newOxiStore(quads?: Quad[]): OxiStore {
    if (!oxigraph) throw new Error("oxigraph is not loaded: call the adapter's init() first");
    return new oxigraph.mod.Store(quads as unknown as Iterable<never> | undefined);
}

export function oxigraphAdapter(): StoreAdapter<OxiStore> {
    return {
        slug: 'oxigraph',
        label: 'oxigraph',
        obtained: 'built',
        init: async () => { await loadOxigraph(); },
        counter: async () => {
            const { mod, wasm } = await loadOxigraph();
            return wasmCounter('oxigraph', mod, wasm);
        },
        build: (quads) => newOxiStore(quads), // bulk via constructor
        newEmpty: () => newOxiStore(),
        addAll: (h, quads) => { for (const q of quads) h.add(q as never); },
        deleteAll: (h, quads) => { for (const q of quads) h.delete(q as never); },
        countMatch: (h, p) => consumeQuads(h.match(p.s as never, p.p as never, p.o as never, p.g as never)),
        matchHeld: (h, p) => {
            const result = h.match(p.s as never, p.p as never, p.o as never, p.g as never);
            return { rows: consumeQuads(result), result };
        },
        // No count API: match() materializes its result array either way, so
        // walking its length is this store's floor for a count.
        countOnly: (h, p) => h.match(p.s as never, p.p as never, p.o as never, p.g as never).length,
        // Our build's `web.d.ts` declares Store from oxigraph's own TypeScript
        // section, which leaves out the wasm-bindgen `free()`.
        dispose: (h) => (h as unknown as { free(): void }).free(),
    };
}

// ─── hdt (wasm, read-only) ───────────────────────────────────────────────────
//
// The hdt crate's wasm surface is read-only: HDT *construction* (`read_nt`)
// spawns OS threads and uses rayon, which trap on wasm32, so the artifact is
// built natively and only opened here. scripts/refresh.sh's js stage builds it
// before the suite runs (see its `hdt_artifact`): this run's dataset, as
// triples, converted by the hdt crate's own CLI — point `HDT_FILE` elsewhere to
// override. The wasm module itself is the bench's own build of the crate's
// bindings: `npm run build:hdt-wasm` → bench/hdt-pkg (see bench/hdt-wasm).

export const HDT_FILE = process.env.HDT_FILE
    ?? resolve(here, '../../target/bench_js/data.hdt');

type HdtWasm = {
    mod: typeof import('./hdt-pkg/hdt_wasm_bench.js');
    wasm: import('./hdt-pkg/hdt_wasm_bench.js').InitOutput;
};
type Hdt = import('./hdt-pkg/hdt_wasm_bench.js').Hdt;
let hdtLoaded: HdtWasm | null = null;
/** hdt-wasm's module and the exports of its wasm instance, loaded once. */
async function hdtMod(): Promise<HdtWasm> {
    if (!hdtLoaded) {
        // Same init path as entry/node.js: hand `init` the wasm bytes directly,
        // because Node's fetch does not speak file: URLs.
        const mod = await import('./hdt-pkg/hdt_wasm_bench.js');
        const wasmPath = resolve(here, 'hdt-pkg/hdt_wasm_bench_bg.wasm');
        const wasm = await mod.default({ module_or_path: readFileSync(wasmPath) });
        hdtLoaded = { mod, wasm };
    }
    return hdtLoaded;
}

/** A probe term in HDT dictionary spelling: IRIs bare, literals with their
 *  quotes — the same conversion the Rust tab's hdt adapter applies. */
function hdtTerm(t: { termType: string; value: string } | null): string | undefined {
    if (!t) return undefined;
    return t.termType === 'Literal' ? `"${t.value}"` : t.value;
}

/** Window for `ids_to_strings`: translating several million ids in one call is
 *  that surface's documented OOM risk, so the full scan feeds it chunks. */
const HDT_TRANSLATE_IDS = 300_000 * 3;

/** Total triples in an HDT store: the harness's check that the pre-built
 *  artifact matches the dataset the other adapters generate in-process. */
function hdtNumTriples(h: Hdt): number {
    return h.triple_ids_with_pattern(undefined, undefined, undefined).length / 3;
}

export function hdtAdapter(): StoreAdapter<Hdt> {
    return {
        slug: 'hdt',
        // Not "(file)": the wasm bindings parse the artifact's bytes into wasm
        // linear memory, so this store answers from memory like the others.
        label: 'hdt',
        obtained: 'loaded',
        counter: async () => {
            const { mod, wasm } = await hdtMod();
            return wasmCounter('hdt-wasm', mod, wasm);
        },
        ingestUnsupported:
            'the wasm bindings are read-only — the artifact is built natively '
            + '(by the hdt crate\'s own CLI) and only opened here',
        quadsUnsupported: 'the HDT format has no named graphs — triples only',
        mutationUnsupported: 'an HDT file is immutable once built',
        // `build` opens the pre-built artifact; the quads argument is only the
        // consistency check that the artifact and this run's generated dataset
        // are the same rows — the probe-count cross-check then verifies the
        // contents, not just the cardinality.
        build: async (quads) => {
            if (!existsSync(HDT_FILE)) {
                throw new Error(
                    `no HDT artifact at ${HDT_FILE} — scripts/refresh.sh --only js builds it, `
                    + 'or point HDT_FILE at one');
            }
            const { mod } = await hdtMod();
            const h = new mod.Hdt(readFileSync(HDT_FILE));
            const n = hdtNumTriples(h);
            if (n !== quads.length) {
                h.free();
                throw new Error(
                    `HDT artifact at ${HDT_FILE} holds ${n} triples but this run's dataset has `
                    + `${quads.length} — rebuild it: BENCH_SIZE=${quads.length} `
                    + 'scripts/refresh.sh --only js');
            }
            return h;
        },
        newEmpty: () => { throw new Error('hdt is read-only'); },
        addAll: () => { throw new Error('hdt is read-only'); },
        deleteAll: () => { throw new Error('hdt is read-only'); },
        countMatch: (h, p) => {
            const ids = h.triple_ids_with_pattern(hdtTerm(p.s), hdtTerm(p.p), hdtTerm(p.o));
            // Materialize every term string, in windows — the counterpart of
            // consumeQuads reading every term value on the quad-shaped stores.
            for (let off = 0; off < ids.length; off += HDT_TRANSLATE_IDS) {
                consumeStrings(h.ids_to_strings(ids.subarray(off, Math.min(off + HDT_TRANSLATE_IDS, ids.length))));
            }
            return ids.length / 3;
        },
        // The id-level read: pattern resolution over the dictionary-encoded
        // triples, no string translated.
        countOnly: (h, p) => h.triple_ids_with_pattern(hdtTerm(p.s), hdtTerm(p.p), hdtTerm(p.o)).length / 3,
        // Its persistent form IS the artifact: snapshot hands over the file's
        // bytes, open parses them — the same reopen the other tabs measure.
        snapshot: async () => readFileSync(HDT_FILE),
        open: async (bytes) => {
            const { mod } = await hdtMod();
            return new mod.Hdt(bytes as Uint8Array);
        },
        dispose: (h) => h.free(),
    };
}

// The variants the comparative tab renders: Dictionary layout across the index
// axis, the same axis the Rust and Python tabs cross. Derived from the layout so
// a variant added above cannot silently join the comparison — a Default-layout
// build here would cost an ingest and a full probe sweep for rows no tab lists.
export const COMPARE_VARIANTS = VORTEX_VARIANTS.filter((v) => v.options.layout === 'dictionary');

// Full matrix for ingest + query.
export const ADAPTERS: StoreAdapter[] = [
    ...COMPARE_VARIANTS.map(vortexAdapter),
    rdfStoresAdapter('default', 'rdf-stores (default)'),
    rdfStoresAdapter('single', 'rdf-stores (1 index)'),
    oxigraphAdapter(),
    hdtAdapter(),
];

/** Vortex's add and delete cells: a store never changes once built, so the
 *  mutation table reads them as unsupported under its one `vortex` slug. */
export const VORTEX_MUTATION_UNSUPPORTED = { slug: 'vortex', reason: 'a vortex-rdf store is immutable once built' };

// Representative subset for mutations (per-quad add/delete is the fair cross-lib
// path); the libraries whose stores never change report them as unsupported.
export const MUT_ADAPTERS: StoreAdapter[] = [
    rdfStoresAdapter('default', 'rdf-stores (default)'),
    oxigraphAdapter(),
];

// ─── Result normalization (dashboard shape) ──────────────────────────────────
export interface Row {
    group: string; variant: string | null; id: string;
    fastest: string; slowest: string; median: string; mean: string;
    fastest_ns: number | null; slowest_ns: number | null;
    median_ns: number | null; mean_ns: number | null;
    samples: string;
    /** Cache regime this row was measured in — 'warm' is a repeat query on an
     *  open store, 'cold' opens one per iteration and answers its first. Absent
     *  on rows where the distinction does not apply (ingest, mutation). */
    regime?: 'cold' | 'warm';
    /** An operation this store cannot perform, as opposed to a slow one. */
    unsupported?: boolean;
    /** A query cell whose one probing run took longer than the suite's time
     *  limit, so it was not measured (see TIMEOUT_MS in compare.worker.ts). */
    timeout?: boolean;
    /** Why, shown as the cell's tooltip. */
    reason?: string;
}

/** What compare.worker.ts writes for one adapter and role, and what
 *  compare.bench.ts reads back. */
export interface WorkerOutput {
    rows: Row[];
    peakRssMb: number | null;
    /** Rows each probe matched, by pattern name. */
    matched: Record<string, number>;
    failures: { phase: string; error: string }[];
    cardinality?: ReturnType<typeof moduli>;
    /** The `memory` role's figures. */
    memoryRun?: JsMemoryRun;
}

/** What dict-memory.worker.ts writes for one cardinality point, and what
 *  dict-memory.bench.ts reads back. */
export interface DictMemoryPoint {
    slug: string; n: number; subjectRatio?: number; objectRatio?: number;
    cardinality: { terms: number; [k: string]: unknown };
    stores: number;
    wasmPerStore: (number | null)[];
    wasmAfterInit: number | null; wasmAfterGen: number | null;
    wasmAfterFirstQuery: number | null; wasmAfterFullScan: number | null;
    wasmAfterFree: number | null;
    jsAfterInit: number; jsAfterBuild: number; jsAfterFirstQuery: number;
    jsAfterFullScan: number;
    rssAfterBuild: number | null; peakRssMb: number | null;
    scanMs: number; decodeMs: number;
    fullRows: number; firstQueryRows: number; decodedChars: number;
}

/** A row with no measurement, whose cell reads `word` with `reason` as its
 *  tooltip rather than rendering as a missing cell, which reads as a benchmark
 *  nobody ran. Its null `median_ns` keeps it out of its column's best/ratio
 *  arithmetic. */
function unmeasuredRow(id: string, word: string, reason: string): Row {
    const [group, variant] = id.split('::');
    return {
        group, variant: variant ?? null, id, reason,
        fastest: word, slowest: word, median: word, mean: word,
        fastest_ns: null, slowest_ns: null, median_ns: null, mean_ns: null,
        samples: '0',
    };
}

/** A row the dashboard renders as 'unsupported'. Mirrors `unsupported_row` in
 *  python/bench/worker.py: an operation a store cannot perform is not a slow
 *  result. */
export function unsupportedRow(id: string, reason: string): Row {
    return { ...unmeasuredRow(id, 'unsupported', reason), unsupported: true };
}

/** A row the dashboard renders as 'timeout': a query cell whose one probing
 *  run took longer than the suite's time limit. */
export function timeoutRow(id: string, reason: string): Row {
    return { ...unmeasuredRow(id, 'timeout', reason), timeout: true };
}

export function collect(bench: Bench, results: Row[], regime?: 'cold' | 'warm'): void {
    for (const task of bench.tasks) {
        const r = task.result;
        if (!r || !('latency' in r) || !r.latency) continue;
        const lat = r.latency; // tinybench reports milliseconds
        const mean_ns = lat.mean * 1e6;
        const median_ns = lat.p50 * 1e6;
        const fastest_ns = lat.min * 1e6;
        const slowest_ns = lat.max * 1e6;
        const idx = task.name.indexOf('::');
        const group = idx >= 0 ? task.name.slice(0, idx) : task.name;
        const variant = idx >= 0 ? task.name.slice(idx + 2) : null;
        results.push({
            group, variant, id: task.name,
            fastest: fmtNs(fastest_ns), slowest: fmtNs(slowest_ns),
            median: fmtNs(median_ns), mean: fmtNs(mean_ns),
            fastest_ns, slowest_ns, median_ns, mean_ns,
            samples: String(lat.samplesCount),
            ...(regime ? { regime } : {}),
        });
    }
}

// tinybench options per phase, in the repetition counts every comparative suite
// shares: 10 measured runs for a query (`QUERY_ITERS` in
// `python/bench/worker.py`, `QUERY_SAMPLES` in `core/benches/support/mod.rs`),
// 3 for the phases that cost seconds each.
//
// `time: 0` is what makes the query count mean 10. tinybench treats `time` as a
// minimum duration and keeps iterating until BOTH budgets are satisfied, so any
// nonzero floor would run a microsecond-scale query tens of thousands of times
// and report a mean over those, against the other tabs' median of 10.
export const QUERY_OPTS: BenchOptions = { time: 0, iterations: 10, warmup: true, warmupIterations: 5, throws: true };
export const HEAVY_OPTS: BenchOptions = { time: 0, iterations: 3, warmup: false, warmupIterations: 0, throws: true };
// The cold arm keeps the query repetition count but drops warmup, for two
// reasons. Warming up a cold measurement is self-contradictory — every
// iteration adopts a fresh store by construction, so there is nothing for a
// preceding run to warm. And each adoption is expensive in a way that does not
// come back: the first query on a `fromBytes` store retains its whole buffer
// past `free()`, and wasm linear memory never shrinks, so warmup runs would
// spend a third of the budget for nothing and trip the wasm allocator.
export const COLD_QUERY_OPTS: BenchOptions = { time: 0, iterations: 10, warmup: false, warmupIterations: 0, throws: true };
// See the comment on FULL_SCAN_PATTERN (datasets.ts): far fewer repetitions of a
// full-table dump.
export const FULL_SCAN_OPTS: BenchOptions = { time: 0, iterations: 3, warmup: false, warmupIterations: 0, throws: true };

// ─── Memory instrumentation ──────────────────────────────────────────────────
//
// `peakRssMb` is the cross-library metric: it is the only figure that means the
// same thing for a wasm-backed store (Vortex, oxigraph) and a pure-JS one
// (rdf-stores). `wasmHeapMb` is for attribution *within* Vortex only — it is
// meaningless for rdf-stores and would understate oxigraph, which has its own
// module. Never rank adapters by it.

/** One field of Linux's `/proc/self/status`, in MB; null off Linux. */
function procStatusMb(field: 'VmHWM' | 'VmRSS'): number | null {
    try {
        const status = readFileSync('/proc/self/status', 'utf8');
        const m = status.match(new RegExp(`^${field}:\\s+(\\d+)\\s+kB`, 'm'));
        return m ? Math.round(Number(m[1]) / 1024) : null;
    } catch {
        return null;
    }
}

/** Linux-only: the kernel-tracked high-water mark, the true peak RSS for this
 * process's whole lifetime — unlike `process.memoryUsage().rss`, which is only a
 * point-in-time reading and can miss a spike between samples. */
export const peakRssMb = (): number | null => procStatusMb('VmHWM');

/** Current (not peak) RSS. Paired with dropping the input quads and forcing a
 * collection, this isolates what a store actually holds: the generated `Quad[]`
 * is well over a gigabyte of JS objects at the default scale, is identical for
 * every adapter, and otherwise swamps the differences between them in the peak. */
export const rssMb = (): number | null => procStatusMb('VmRSS');

/** JS heap in use, after forcing a collection. Requires `--expose-gc` (every
 * worker spawn wires it in); without it this is a point-in-time reading that may
 * include garbage. */
export function jsHeapMb(): number {
    global.gc?.();
    return Math.round(process.memoryUsage().heapUsed / 1048576);
}

/** Vortex's wasm linear memory, in MB: the bench build's, which ./vortex.ts
 * initialized at import. Linear memory only ever grows, so this is
 * simultaneously the current and the peak figure. */
export async function wasmHeapMb(): Promise<number> {
    return Math.round(vortexWasm.memory.buffer.byteLength / 1048576);
}

// ─── Memory runs: the JS heap ────────────────────────────────────────────────
//
// The memory role reads live bytes: a store's wasm counter (WasmCounter in
// util.ts) plus the JS heap's. These need `--expose-gc`, which every worker
// spawn passes, and fail loudly without it.

/** The JS heap's live bytes: `heapUsed`, after a full collection. */
export function heapUsedBytes(): number {
    global.gc!();
    return process.memoryUsage().heapUsed;
}

/** Hold at least `bytes` of JS heap until the returned function is called:
 *  an array of doubles 64 KiB larger than `bytes`, so the readings' own
 *  garbage cannot pull the rise below `bytes`. Not a typed array, whose
 *  memory is external, outside `heapUsed`. */
export function holdJsHeap(bytes: number): () => void {
    let block: number[] | null = new Array(Math.ceil(bytes / 8) + 8192).fill(0.5);
    return () => { block = null; };
}

/** Let the process settle before a reading of `live`, the run's live bytes.
 *  A round collects, gives the event loop a 50 ms turn so FinalizationRegistry
 *  callbacks run (a freed Vortex store's term dictionary is released by one,
 *  and so is each oxigraph quad or term a read left unfreed), then collects
 *  what they released. One turn does not always let them all run: V8 runs one
 *  registry's callbacks per task, and after a large read they take seconds.
 *  So rounds repeat until one frees less than 1 MiB, 10 at most
 *  (`settleRounds` in util.ts). */
export async function settle(live: () => number): Promise<void> {
    await settleRounds(async () => {
        global.gc!();
        await new Promise((resolve) => setTimeout(resolve, 50));
        global.gc!();
    }, live);
}
