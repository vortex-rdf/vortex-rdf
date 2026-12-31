// Term validation and malformed input at every quad entry point, and the
// rules for pattern terms.
import { describe, test, expect } from 'vitest';
import { Readable } from 'node:stream';
import type { Quad, Term } from '@rdfjs/types';
import { VortexRdfStore, deserializeRdf, serializeRdf } from '@vortex-rdf/vortex-rdf-store';
import { NEW_QUAD, df, ex, nquadsStore } from './support.js';

describe('term validation and malformed input', () => {
    const good = NEW_QUAD;
    const s = { termType: 'NamedNode', value: 'http://example.org/s' };
    const p = { termType: 'NamedNode', value: 'http://example.org/p' };
    const o = { termType: 'Literal', value: 'o' };
    const badObject = { subject: { termType: 'Literal', value: 'x' }, predicate: p, object: o } as unknown as Quad;

    test('the packed path reports the index of a malformed quad', async () => {
        await expect(VortexRdfStore.fromQuads([badObject])).rejects.toThrow(/Invalid quad object at index 0/);
        await expect(VortexRdfStore.fromQuads([good, badObject])).rejects.toThrow(/Invalid quad object at index 1/);
        // A non-string term value is malformed, not coerced.
        const numeric = { subject: s, predicate: p, object: { termType: 'Literal', value: 42 } } as unknown as Quad;
        await expect(VortexRdfStore.fromQuads([numeric])).rejects.toThrow(/Invalid quad object at index 0/);
    });

    test('the packed path reports a malformed quad by its index in the whole array', async () => {
        // The array is packed and decoded 65,536 quads at a time; the last
        // quad sits in the second chunk. One malformed quad is caught by the
        // packer, the other's IRI by the Rust-side term constructor.
        const n = 70_000;
        const quads = Array.from({ length: n }, (_, i) => df.quad(ex(`s${i}`), ex('p'), df.literal('o')));
        const badIri = { subject: { termType: 'NamedNode', value: 'not an iri' }, predicate: p, object: o } as unknown as Quad;
        for (const malformed of [badObject, badIri]) {
            const input = [...quads.slice(0, n - 1), malformed];
            const atLast = new RegExp(`Invalid quad object at index ${n - 1}$`);
            await expect.soft(VortexRdfStore.fromQuads(input)).rejects.toThrow(atLast);
        }
    });

    test('the stream path reports the position of a malformed quad', async () => {
        const stream = Readable.from([good, badObject], { objectMode: true });
        await expect(VortexRdfStore.fromQuads(stream)).rejects
            .toThrow(/Invalid quad object in RDF\/JS stream at position 1/);
    });

    test('has throws a malformed quad object as an Error', async () => {
        const store = await nquadsStore();
        expect(() => store.has({} as any)).toThrow(/Invalid quad/);
        expect(() => store.has({} as any)).toThrow(Error);
    });

    test('fromBytes / fromQuads reject garbage input', async () => {
        await expect(VortexRdfStore.fromBytes(new Uint8Array([1, 2, 3]))).rejects.toThrow();
        await expect(VortexRdfStore.fromQuads(42 as any)).rejects.toThrow();
    });

    test('every quad entry point rejects a malformed term', async () => {
        const store = await nquadsStore();
        const cases = [
            { subject: s, predicate: p, object: { termType: 'Variable', value: 'v' } },
            { subject: s, predicate: { termType: 'Literal', value: 'p' }, object: o },
            { subject: s, predicate: p, object: o, graph: { termType: 'Literal', value: 'g' } },
            { subject: s, predicate: p, object: o, graph: { termType: 'Variable', value: 'g' } },
            { subject: s, predicate: p, object: { termType: 'Literal' } },
            { subject: { termType: 'NamedNode', value: 'not an iri' }, predicate: p, object: o },
            // A bare string is a NamedNode only in a pattern, never in a quad.
            { subject: s, predicate: p, object: 'http://example.org/o' },
            // An invalid datatype IRI is an error, never a plain literal.
            {
                subject: s,
                predicate: p,
                object: { termType: 'Literal', value: 'o', datatype: { termType: 'NamedNode', value: 'not an iri' } },
            },
            // So is a language that is not a string.
            { subject: s, predicate: p, object: { termType: 'Literal', value: 'o', language: 42 } },
            // A datatype is a NamedNode, never a bare IRI string.
            {
                subject: s,
                predicate: p,
                object: { termType: 'Literal', value: '5', datatype: 'http://www.w3.org/2001/XMLSchema#integer' },
            },
        ] as unknown as Quad[];
        for (const quad of cases) {
            // Soft, so that one run reports every entry point that accepts a case.
            expect.soft(() => store.has(quad)).toThrow(/Invalid quad object/);
            await expect.soft(VortexRdfStore.fromQuads([quad])).rejects.toThrow(/Invalid quad object at index 0/);
            await expect.soft(VortexRdfStore.fromQuads(Readable.from([quad], { objectMode: true }))).rejects
                .toThrow(/Invalid quad object in RDF\/JS stream at position 0/);
        }
        expect(await store.size()).toBe(6);
    });

    test('an absent graph field means the default graph', async () => {
        const graphless = { subject: s, predicate: p, object: o } as unknown as Quad;
        for (const store of [
            await VortexRdfStore.fromQuads([graphless]),
            await VortexRdfStore.fromQuads(Readable.from([graphless], { objectMode: true })),
        ]) {
            expect(store.has(df.quad(ex('s'), ex('p'), df.literal('o')))).toBe(true);
            expect(store.has(graphless)).toBe(true);
            expect(store.countQuads(null, null, null, df.defaultGraph())).toBe(1);
        }
    });

    test('blank-node labels are validated on both ingest paths', async () => {
        const store = await nquadsStore();
        const bad = df.quad(df.blankNode('not a label'), ex('p'), df.literal('o'));
        await expect(VortexRdfStore.fromQuads([bad])).rejects.toThrow(/Invalid quad object at index 0/);
        await expect(VortexRdfStore.fromQuads(Readable.from([bad], { objectMode: true }))).rejects
            .toThrow(/Invalid quad object in RDF\/JS stream at position 0/);
        expect(() => store.has(bad)).toThrow(/Invalid quad object/);
    });

    test('an invalid pattern term throws instead of matching everything', async () => {
        const store = await nquadsStore();
        expect(() => store.getQuads(df.literal('x'), null, null, null)).toThrow(/Invalid subject term/);
        expect(() => store.countQuads(null, df.literal('x'), null, null)).toThrow(/Invalid predicate term/);
        expect(() => store.countQuads(null, null, { termType: 'Nope', value: '' } as unknown as Term, null))
            .toThrow(/Invalid object term/);
        expect(() => store.match(null, null, null, df.literal('g'))).toThrow(/Invalid graph term/);
        expect(() => store.matchCodes(null, null, null, df.literal('g'))).toThrow(/Invalid graph term/);
        expect(() => store.countQuads(df.namedNode('not an iri'), null, null, null)).toThrow(Error);
        // An invalid datatype IRI throws instead of matching the plain literal "lit".
        expect(() => store.countQuads(null, null, df.literal('lit', df.namedNode('not an iri')), null))
            .toThrow(/Invalid object term/);
        // So does a datatype that is a bare IRI string, not a NamedNode.
        const bareDatatype = { termType: 'Literal', value: '42', datatype: 'http://www.w3.org/2001/XMLSchema#integer' };
        expect(() => store.countQuads(null, null, bareDatatype as unknown as Term, null)).toThrow(/Invalid object term/);
    });

    test('a Variable term is a wildcard', async () => {
        const store = await nquadsStore();
        expect(store.countQuads(df.variable('s'), df.variable('p'), df.variable('o'), df.variable('g'))).toBe(6);
        expect(store.countQuads(df.variable('s'), ex('p1'), null, null)).toBe(3);
    });

    test('a bare IRI string is accepted as a NamedNode pattern term', async () => {
        const store = await nquadsStore();
        expect(store.countQuads('http://example.org/s1', null, null, null)).toBe(2);
        expect(store.getQuads(null, 'http://example.org/p1', null, null).length).toBe(3);
        expect(store.countQuads(null, null, null, 'http://example.org/g1')).toBe(1);
    });
});

// A JS error type per kind of fault: a `TypeError` for an argument of the
// wrong kind or shape (an argument core refuses included), a `RangeError` for
// a number outside its range, an `Error` for a read the store cannot do.
describe('error types', () => {
    const badQuad = {} as unknown as Quad;

    test('a malformed term, quad or name is a TypeError', async () => {
        const store = await nquadsStore();
        expect(() => store.getQuads(df.literal('x'), null, null, null)).toThrow(TypeError);
        expect(() => store.match(null, null, null, df.literal('g'))).toThrow(TypeError);
        expect(() => store.countQuads(null, { termType: 'Nope', value: '' } as unknown as Term)).toThrow(TypeError);
        expect(() => store.countQuads(10n as unknown as Term)).toThrow(TypeError);
        expect(() => store.has(badQuad)).toThrow(TypeError);
        await expect(VortexRdfStore.fromQuads([NEW_QUAD, badQuad])).rejects.toThrow(TypeError);
        // The packer and the Rust-side term constructors alike.
        await expect(VortexRdfStore.fromQuads([badQuad])).rejects.toThrow(TypeError);
        const badIri = df.quad(df.namedNode('not an iri'), ex('p'), df.literal('o'));
        await expect(VortexRdfStore.fromQuads([badIri])).rejects.toThrow(TypeError);
        await expect(VortexRdfStore.fromQuads(Readable.from([badQuad], { objectMode: true }))).rejects.toThrow(TypeError);
        await expect(VortexRdfStore.fromQuads(42 as unknown as Quad[])).rejects.toThrow(TypeError);
        // Names and spellings core refuses.
        await expect(VortexRdfStore.fromString('', 'nope' as never)).rejects.toThrow(TypeError);
        await expect(store.toRdf('nope' as never)).rejects.toThrow(TypeError);
        expect(() => store.termDict()!.encode('"unterminated')).toThrow(TypeError);
        // Build options.
        for (const options of [{ layout: 'nope' }, { layout: 5 }, { indexes: 'nope' }, { indexes: ['nope'] }, { indexes: [5] }]) {
            await expect(nquadsStore(options as never), JSON.stringify(options)).rejects.toThrow(TypeError);
        }
    });

    test('a number that is no term code is a RangeError, a code that is no number a TypeError', async () => {
        const store = await nquadsStore();
        const dict = store.termDict()!;
        expect(() => dict.decode(-1)).toThrow(RangeError);
        expect(() => dict.decode(1.5)).toThrow(RangeError);
        expect(() => dict.decode('1' as unknown as number)).toThrow(TypeError);
        expect(() => store.countQuads(-1)).toThrow(RangeError);
    });

    test('what the store cannot do is an Error of no narrower type', async () => {
        const strings = await nquadsStore({ layout: 'default' });
        for (const read of [() => strings.countQuads(0), () => strings.getQuads(null, null, null, null, { keep: { p: [0] } })]) {
            let thrown: unknown;
            try {
                read();
            } catch (error) {
                thrown = error;
            }
            expect(thrown).toBeInstanceOf(Error);
            expect(thrown).not.toBeInstanceOf(TypeError);
            expect(thrown).not.toBeInstanceOf(RangeError);
        }
        await expect(VortexRdfStore.fromBytes(new Uint8Array([1, 2, 3]))).rejects.not.toThrow(TypeError);
    });
});

// wasm-bindgen's glue checks no string it passes to Rust, so each export that
// takes one checks it itself.
describe('a string argument that is no string', () => {
    const values: [unknown, string][] = [[5, 'number'], [null, 'null'], [{}, 'object']];

    /** Every value of `values` handed to `call` rejects with a `TypeError`
     *  naming the argument as `what`. */
    async function rejectsNonStrings(what: string, call: (value: any) => Promise<unknown>): Promise<void> {
        for (const [value, shape] of values) {
            const message = `${what} is a string, got ${shape}`;
            const thrown = await call(value).then(() => undefined, (error: unknown) => error);
            expect(thrown, message).toBeInstanceOf(TypeError);
            expect((thrown as TypeError).message).toBe(message);
        }
    }

    test('TermDict.encode throws a TypeError', async () => {
        const dict = (await nquadsStore()).termDict()!;
        for (const [value, shape] of [...values, [[], 'an array'] as const]) {
            const message = `a term is a string, got ${shape}`;
            expect(() => dict.encode(value as string), message).toThrow(TypeError);
            expect(() => dict.encode(value as string), message).toThrow(new TypeError(message));
        }
    });

    test('fromString rejects a text that is no string', async () => {
        await rejectsNonStrings('the RDF text', (text) => VortexRdfStore.fromString(text, 'ntriples'));
    });

    test('fromString rejects a format that is no string', async () => {
        await rejectsNonStrings('a format name', (format) => VortexRdfStore.fromString('', format));
    });

    test('toRdf rejects a format that is no string', async () => {
        const store = await nquadsStore();
        await rejectsNonStrings('a format name', (format) => store.toRdf(format));
    });

    test('serializeRdf rejects an input that is no string', async () => {
        await rejectsNonStrings('the RDF text', (input) => serializeRdf(input, 'ntriples'));
    });

    test('serializeRdf rejects a format that is no string', async () => {
        await rejectsNonStrings('a format name', (format) => serializeRdf('', format));
    });

    test('deserializeRdf rejects a format that is no string', async () => {
        const bytes = await (await nquadsStore()).toBytes();
        await rejectsNonStrings('a format name', (format) => deserializeRdf(bytes, format));
    });

    test('the arguments are checked in their order, before anything is read', async () => {
        const five = 5 as any;
        await expect(VortexRdfStore.fromString(five, five)).rejects
            .toThrow(new TypeError('the RDF text is a string, got number'));
        await expect(serializeRdf(five, five)).rejects
            .toThrow(new TypeError('the RDF text is a string, got number'));
        // Bytes that are no store are not read.
        await expect(deserializeRdf(new Uint8Array([1, 2, 3]), five)).rejects
            .toThrow(new TypeError('a format name is a string, got number'));
    });
});

describe('a refusal names null and an array as what they are', () => {
    test('a code, a count, a column name, a term code and a predicate key', async () => {
        const store = await nquadsStore();
        const dict = store.termDict()!;
        const predicate = (keys: object) => dict.filterRanges({ kind: 'contains', arg: '"a"', ...keys } as any);
        const refusals: [() => unknown, string][] = [
            [() => store.countQuads(null, null, null, null, { keep: { o: [null as any] } }), 'a keep code is a number, got null'],
            [() => store.countQuads(null, null, null, null, { limit: [] as any }), 'limit is a number, got an array'],
            [() => store.matchCodeBounds(null as any), 'a column name is a string, got null'],
            [
                () => dict.decode(null as any),
                'a term code is a number, an integer from 0 to 2^53 - 1 (Number.MAX_SAFE_INTEGER), got null',
            ],
            [() => predicate({ asStr: [] }), "a predicate's asStr is a boolean, got an array"],
            [() => predicate({ arg: [] }), "a predicate's arg is a string, got an array"],
            [() => predicate({ case: [] }), "a predicate's case is 'lower' or 'upper', got an array"],
        ];
        for (const [call, message] of refusals) {
            expect.soft(call, message).toThrow(TypeError);
            expect.soft(call, message).toThrow(new TypeError(message));
        }
    });
});
