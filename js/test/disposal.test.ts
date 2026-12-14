// Freeing the wasm handles: the store, its TermDict, the iterables over the
// CodeChunks and ProbeAnswers handles, and the QuadChunks handle under match's
// stream.
import { describe, test, expect } from 'vitest';
import { TermDict, VortexRdfStore } from '@vortex-rdf/vortex-rdf-store';
// The wasm iterator handles, which the package entries do not re-export.
import { CodeChunks, ProbeAnswers, QuadChunks } from '../pkg/web/vortex_rdf.js';
import { columnArrays, drainChunks, nquadsStore } from './support.js';

describe('disposal', () => {
    test('a freed store throws on use', async () => {
        const store = await nquadsStore();
        const dict = store.termDict()!;
        store.free();
        expect(() => store.countQuads(null, null, null, null)).toThrow();
        expect(() => store.match(null, null, null, null)).toThrow();
        // The dictionary handle is independent of the store's lifetime.
        expect(dict.decode(0)).toBeDefined();
        dict.free();
        expect(() => dict.decode(0)).toThrow();
    });

    test('Symbol.dispose is free on every wasm handle', () => {
        expect(typeof VortexRdfStore.prototype[Symbol.dispose]).toBe('function');
        expect(VortexRdfStore.prototype[Symbol.dispose]).toBe(VortexRdfStore.prototype.free);
        expect(typeof TermDict.prototype[Symbol.dispose]).toBe('function');
        expect(TermDict.prototype[Symbol.dispose]).toBe(TermDict.prototype.free);
        // The iterator handles under matchCodeChunks and matchCodesMany, and
        // under match's stream, which the package does not export: their
        // iterables and the stream free them.
        expect(typeof CodeChunks.prototype[Symbol.dispose]).toBe('function');
        expect(CodeChunks.prototype[Symbol.dispose]).toBe(CodeChunks.prototype.free);
        expect(typeof ProbeAnswers.prototype[Symbol.dispose]).toBe('function');
        expect(ProbeAnswers.prototype[Symbol.dispose]).toBe(ProbeAnswers.prototype.free);
        expect(typeof QuadChunks.prototype[Symbol.dispose]).toBe('function');
        expect(QuadChunks.prototype[Symbol.dispose]).toBe(QuadChunks.prototype.free);
    });

    test('an iterable keeps reading its store as it was once the store is freed', async () => {
        const store = await nquadsStore();
        const whole = drainChunks(store.matchCodeChunks(null, null, null, null, { batchRows: 2 })!);
        const answersBefore = [...store.matchCodesMany([{}, {}])].map((cols) => columnArrays(cols!));
        const chunks = store.matchCodeChunks(null, null, null, null, { batchRows: 2 })![Symbol.iterator]();
        const answers = store.matchCodesMany([{}, {}])[Symbol.iterator]();
        const first = chunks.next();
        expect(answers.next().value).not.toBeNull();
        store.free();
        const rest = drainChunks({ [Symbol.iterator]: () => chunks });
        expect([first.value.length, ...rest.sizes]).toEqual(whole.sizes);
        expect([...first.value.s, ...rest.cols.s!]).toEqual(whole.cols.s);
        expect(columnArrays(answers.next().value!)).toEqual(answersBefore[1]);
        expect(answers.next()).toEqual({ done: true, value: undefined });
    });

    test('return() and Symbol.dispose end the iterables', async () => {
        const store = await nquadsStore();
        const makers = [
            () => store.matchCodeChunks(null, null, null, null, { batchRows: 1 })!,
            () => store.matchCodesMany([{}, {}, {}]),
        ];
        for (const make of makers) {
            // A for…of left early calls return().
            const left = make();
            let pulled = 0;
            for (const _ of left) {
                pulled++;
                break;
            }
            expect(pulled).toBe(1);
            expect(left[Symbol.iterator]().next()).toEqual({ done: true, value: undefined });
            const disposed = make();
            expect(disposed[Symbol.iterator]().next().done).toBe(false);
            disposed[Symbol.dispose]();
            disposed[Symbol.dispose]();
            expect(disposed[Symbol.iterator]().next()).toEqual({ done: true, value: undefined });
        }
    });
});
