// Probes on every read: a number in a pattern position is the code of the
// term there, and match and getQuads narrow a match by the read options
// (keep, offset, limit) as countQuads and matchCodes do.
import { describe, test, expect } from 'vitest';
import type { Quad, Term } from '@rdfjs/types';
import type { CodeColumns, Probe, ReadOptions } from '@vortex-rdf/vortex-rdf-store';
import { NEW_QUAD, VARIANTS, collect, df, drainChunks, ex, nquadsStore, quadKey } from './support.js';

const keys = (quads: Quad[]) => quads.map(quadKey);

/** A pattern: four positions, each a term, a code or a wildcard. */
type Pattern = [Term | number | null, Term | number | null, Term | number | null, Term | number | null];

/** The rows of code columns as `s p o g` strings, sorted. */
function rowSet(cols: CodeColumns | Partial<Record<'s' | 'p' | 'o' | 'g', number[]>>, length: number): string[] {
    const at = (column: ArrayLike<number> | undefined, i: number) => column![i];
    return Array.from({ length }, (_, i) => [cols.s, cols.p, cols.o, cols.g].map((c) => at(c, i)).join(' ')).sort();
}

const DICTIONARY_VARIANTS = VARIANTS.filter(({ options }) => options.layout === 'dictionary');

describe('a number in a pattern position is a term code', () => {
    for (const { name, options } of DICTIONARY_VARIANTS) {
        test(`${name}: every read answers a code pattern as the term pattern it spells`, async () => {
            const store = await nquadsStore(options);
            const dict = store.termDict()!;
            const code = (term: string) => dict.encode(term)!;
            const iri = (local: string) => code(`<http://example.org/${local}>`);
            const pairs: [Pattern, Pattern][] = [
                [[ex('s2'), null, null, null], [iri('s2'), null, null, null]],
                [[null, ex('p1'), null, null], [null, iri('p1'), null, null]],
                [[null, ex('p1'), ex('o1'), null], [null, iri('p1'), iri('o1'), null]],
                [[null, null, df.literal('lit'), null], [null, null, code('"lit"'), null]],
                [[null, null, null, ex('g1')], [null, null, null, iri('g1')]],
                [[null, null, null, df.defaultGraph()], [null, null, null, code('')]],
                [[ex('s2'), ex('p1'), ex('o2'), ex('g1')], [iri('s2'), iri('p1'), iri('o2'), iri('g1')]],
                // Terms and codes mix.
                [[ex('s2'), ex('p1'), null, null], [ex('s2'), iri('p1'), null, null]],
                [[null, ex('p1'), ex('o1'), null], [null, ex('p1'), iri('o1'), null]],
            ];
            for (const [terms, codes] of pairs) {
                const label = codes.map((c) => (typeof c === 'number' ? c : c?.value ?? null)).join(', ');
                const want = keys(store.getQuads(...(terms as [Term | null, Term | null, Term | null, Term | null]))).sort();
                expect(want.length, label).toBeGreaterThan(0);
                const got = store.getQuads(...codes);
                expect(keys(got).sort(), label).toEqual(want);
                // match streams getQuads' quads, in getQuads' order.
                expect(keys(await collect(store.match(...codes))), label).toEqual(keys(got));
                expect(store.countQuads(...codes), label).toBe(want.length);
                expect(store.countQuads(...codes, { limit: 1 }), label).toBe(1);
                const cols = store.matchCodes(...codes)!;
                const termCols = store.matchCodes(...(terms as [Term | null, Term | null, Term | null, Term | null]))!;
                expect(rowSet(cols, cols.length), label).toEqual(rowSet(termCols, termCols.length));
                const chunked = drainChunks(store.matchCodeChunks(...codes, { batchRows: 1 })!);
                const chunkedRows = chunked.sizes.reduce((rows, size) => rows + size, 0);
                expect(rowSet(chunked.cols, chunkedRows), label).toEqual(rowSet(cols, cols.length));
                const probe: Probe = { s: codes[0], p: codes[1], o: codes[2], g: codes[3] };
                expect(store.countQuadsMany([codes, probe]), label).toEqual([want.length, want.length]);
                const [answer] = [...store.matchCodesMany([probe])];
                expect(rowSet(answer!, answer!.length), label).toEqual(rowSet(cols, cols.length));
            }
        });
    }

    test('a code no quad holds there, or past the dictionary, matches nothing', async () => {
        const store = await nquadsStore({ layout: 'dictionary' });
        const s1 = store.termDict()!.encode('<http://example.org/s1>')!;
        for (const pattern of [[2 ** 40, null, null, null], [null, s1, null, null], [null, null, null, s1]] as Pattern[]) {
            const label = pattern.join(', ');
            expect(store.countQuads(...pattern), label).toBe(0);
            expect(store.getQuads(...pattern), label).toEqual([]);
            expect(await collect(store.match(...pattern)), label).toEqual([]);
            expect(store.matchCodes(...pattern)!.length, label).toBe(0);
        }
    });

    test('a number that is no code throws a RangeError from the call, on every layout', async () => {
        for (const layout of ['dictionary', 'default'] as const) {
            const store = await nquadsStore({ layout });
            for (const bad of [-1, 1.5, NaN, Infinity, 2 ** 53]) {
                const label = `${layout} ${bad}`;
                expect(() => store.countQuads(bad), label).toThrow(RangeError);
                expect(() => store.getQuads(null, bad), label).toThrow(RangeError);
                expect(() => store.match(null, null, bad), label).toThrow(RangeError);
                expect(() => store.matchCodes(null, null, null, bad), label).toThrow(RangeError);
                expect(() => store.matchCodeChunks(bad), label).toThrow(RangeError);
                expect(() => store.countQuadsMany([[bad, null, null, null]]), label).toThrow(RangeError);
                expect(() => store.matchCodesMany([{ p: bad }]), label).toThrow(RangeError);
            }
        }
    });

    test('a code position needs code-addressable rows', async () => {
        const strings = await nquadsStore({ layout: 'default' });
        expect(() => strings.countQuads(0)).toThrow(/no term dictionary/);
        expect(() => strings.getQuads(null, 0)).toThrow(/no term dictionary/);
        await expect(collect(strings.match(null, null, 0))).rejects.toThrow(/no term dictionary/);
        // The code reads answer `null` without codes, as for any pattern.
        expect(strings.matchCodes(0)).toBeNull();
        expect(strings.matchCodeChunks(0)).toBeNull();
        expect([...strings.matchCodesMany([{ s: 0 }])]).toEqual([null]);

        const tailed = await nquadsStore({ layout: 'dictionary' });
        await tailed.addQuad(NEW_QUAD);
        expect(() => tailed.countQuads(0)).toThrow(/tail/);
        expect(() => tailed.getQuads(0)).toThrow(/tail/);
    });
});

describe('match and getQuads take the read options', () => {
    for (const { name, options } of VARIANTS) {
        test(`${name}: a window takes the rows of the match in its order`, async () => {
            const store = await nquadsStore(options);
            const patterns: [Term | null, Term | null, Term | null, Term | null][] = [
                [null, null, null, null],
                [null, ex('p1'), null, null],
                [ex('s2'), null, null, null],
            ];
            const windows: [number, number | undefined][] = [[0, 2], [1, 3], [3, 10], [6, 1], [0, 0], [2, undefined]];
            for (const pattern of patterns) {
                const all = keys(store.getQuads(...pattern));
                for (const [offset, limit] of windows) {
                    const label = `${pattern.map((t) => t?.value ?? null).join(', ')} [${offset}, ${limit}]`;
                    const want = all.slice(offset, limit === undefined ? undefined : offset + limit);
                    const window: ReadOptions = { offset, limit };
                    expect(keys(store.getQuads(...pattern, window)), label).toEqual(want);
                    expect(keys(await collect(store.match(...pattern, window))), label).toEqual(want);
                }
            }
        });
    }

    test('a keep narrows a match before its window', async () => {
        const store = await nquadsStore({ layout: 'dictionary' });
        const dict = store.termDict()!;
        const p1 = dict.encode('<http://example.org/p1>')!;
        const o1 = dict.encode('<http://example.org/o1>')!;
        const all = store.getQuads();
        const kept = keys(all.filter((q) => q.predicate.value === 'http://example.org/p1'));
        const keep = { p: [p1] };
        expect(keys(store.getQuads(null, null, null, null, { keep }))).toEqual(kept);
        expect(keys(await collect(store.match(null, null, null, null, { keep })))).toEqual(kept);
        const narrowed: ReadOptions = { keep: { o: { start: o1, end: o1 + 1 } }, offset: 1, limit: 1 };
        const want = keys(store.getQuads(null, ex('p1'), null, null).filter((q) => q.object.value === 'http://example.org/o1'));
        expect(keys(store.getQuads(null, ex('p1'), null, null, narrowed))).toEqual(want.slice(1, 2));
        expect(keys(await collect(store.match(null, ex('p1'), null, null, narrowed)))).toEqual(want.slice(1, 2));
    });

    test('a keep needs code-addressable rows', async () => {
        const strings = await nquadsStore({ layout: 'default' });
        const keep = { keep: { p: [0] } };
        expect(() => strings.getQuads(null, null, null, null, keep)).toThrow(/keep needs the Dictionary layout/);
        await expect(collect(strings.match(null, null, null, null, keep))).rejects
            .toThrow(/keep needs the Dictionary layout/);
        // A window works on every layout.
        expect(strings.getQuads(null, null, null, null, { limit: 2 }).length).toBe(2);
    });

    test('malformed read options throw from the call', async () => {
        for (const layout of ['dictionary', 'default'] as const) {
            const store = await nquadsStore({ layout });
            const bad: [unknown, ErrorConstructor][] = [
                ['keep', TypeError],
                [{ keep: { p: [-1] } }, RangeError],
                [{ limit: -1 }, RangeError],
                [{ offset: '1' }, TypeError],
                [{ batchRows: 2 }, TypeError],
                [{ columns: ['s'] }, TypeError],
                [{ bogus: 1 }, TypeError],
            ];
            for (const [options, error] of bad) {
                const label = `${layout} ${JSON.stringify(options)}`;
                expect(() => store.getQuads(null, null, null, null, options as ReadOptions), label).toThrow(error);
                expect(() => store.match(null, null, null, null, options as ReadOptions), label).toThrow(error);
            }
        }
    });
});
