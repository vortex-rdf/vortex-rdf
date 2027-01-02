// The kernels of a grouped aggregate (the group ids of key columns, the fold
// of a value column by them, the sums over row selections) and the two reads
// of a pattern's column, its code bounds and its value counts. The rules are
// core's; these tests pin what crosses the boundary: every type of values in,
// every partial, sum, code and count out, and the refusals. Every literal is
// worked out by hand from the typed terms' file and from `REPEATS`; the
// Python and Java tests hold the same ones. A store in JS is always resident,
// so each test reads one built from text and one read back from its bytes.
import { beforeAll, describe, test, expect } from 'vitest';
import { readFileSync } from 'node:fs';
import {
    VortexRdfStore,
    foldByGroup,
    groupIds,
    sumSelections,
    type BuildOptions,
    type CodeRange,
    type FoldSums,
    type FoldValues,
    type GroupFold,
    type IndexType,
    type SelectionSums,
    type TermDict,
    type ValueColumn,
} from '@vortex-rdf/vortex-rdf-store';

const TYPED_TERMS = readFileSync(
    new URL('../../core/src/tests/fixtures/typed-terms.nt', import.meta.url),
    'utf8',
);

/** Twelve triples whose objects are the integers 2, 1, 0, over and over: codes
 *  1 to 3 are the integers 0 to 2, 4 to 15 the subjects and 16 the predicate. */
const REPEATS = Array.from({ length: 12 }, (_, i) => {
    const subject = `<http://ex.org/s${String(i).padStart(2, '0')}>`;
    return `${subject} <http://ex.org/v> "${2 - (i % 3)}"^^<http://www.w3.org/2001/XMLSchema#integer> .\n`;
}).join('');

/** The predicate of every triple of the typed terms and of `REPEATS`. */
const V = 'http://ex.org/v';

const ORIGINS = ['built from text', 'read back from bytes'];

/** A store of the N-Triples `text`, built from it or read back from its bytes. */
async function storeOf(text: string, origin: string, options?: BuildOptions): Promise<VortexRdfStore> {
    const built = await VortexRdfStore.fromString(text, 'ntriples', options);
    return origin === 'built from text' ? built : await VortexRdfStore.fromBytes(await built.toBytes());
}

/** The half-open code range `start..end`. */
const range = (start: number, end: number): CodeRange => ({ start, end });

/** `rows` zeros: the group ids of rows all in group 0. */
const zeros = (rows: number): number[] => new Array(rows).fill(0);

const f64 = (...numbers: number[]) => Float64Array.from(numbers);

/** The fold with these partials and sums, none of them wrapped. */
function fold(
    counts: number[],
    nulls: number[],
    least: number[],
    greatest: number[],
    sums: FoldSums | null,
): GroupFold {
    return {
        length: counts.length,
        counts: f64(...counts),
        nulls: f64(...nulls),
        least: f64(...least),
        greatest: f64(...greatest),
        sums,
        overflowed: new Uint8Array(counts.length),
    };
}

/** The sums of selections with these partials, none of them wrapped. */
function selected(counts: number[], nulls: number[], sums: FoldSums | null): SelectionSums {
    return {
        length: counts.length,
        counts: f64(...counts),
        nulls: f64(...nulls),
        sums,
        overflowed: new Uint8Array(counts.length),
    };
}

/** What `matchValueCounts` answers for these codes, each with its rows. */
const counted = (codes: number[], counts: number[]) => ({
    codes: f64(...codes),
    counts: f64(...counts),
    length: codes.length,
});

/** The codes `start` to `end`, exclusive. */
const span = (start: number, end: number): number[] => Array.from({ length: end - start }, (_, i) => start + i);

/** A fold of each value column: its codes, a group id a row, the groups, and the fold. */
const FOLDS: [ValueColumn, CodeRange, number[], number, GroupFold][] = [
    [
        'int',
        range(14, 20),
        [0, 1, 0, 1, 0, 1],
        3,
        fold([3, 2, 0], [0, 1, 0], [0, 1, -1], [4, 3, -1], BigInt64Array.of(9007199254740996n, 19n, 0n)),
    ],
    [
        'decimal',
        range(8, 11),
        zeros(3),
        1,
        // 100000000000000000000.25, as the two words of 10000000000000000000025.
        { ...fold([3], [0], [0], [2], BigInt64Array.of(1864712049423024153n, 542n)), scale: 2 },
    ],
    ['boolean', range(5, 8), zeros(3), 1, fold([2], [1], [0], [1], null)],
    ['date', range(20, 25), zeros(5), 1, fold([3], [2], [2], [0], null)],
    ['tz_offset', range(20, 25), zeros(5), 1, fold([3], [2], [2], [3], null)],
    ['datetime', range(20, 25), zeros(5), 1, fold([2], [3], [1], [1], BigInt64Array.of(2427840000000000n))],
    ['double', range(11, 13), zeros(2), 1, fold([1], [1], [0], [0], Float64Array.of(15))],
    ['float', range(13, 14), zeros(1), 1, fold([1], [0], [0], [0], Float32Array.of(2.5))],
];

test('groupIds numbers the groups as first seen', () => {
    const column = [5, 3, 5, 9, 3, 5];
    const other = [1, 1, 2, 1, 1, 1];
    for (const list of [(codes: number[]) => codes, (codes: number[]) => Float64Array.from(codes)]) {
        expect(groupIds([list(column)])).toEqual({ ids: f64(0, 1, 0, 2, 1, 0), firstRows: f64(0, 1, 3) });
        expect(groupIds([list(column), list(other)])).toEqual({
            ids: f64(0, 1, 2, 3, 1, 0),
            firstRows: f64(0, 1, 2, 3),
        });
    }
    expect(groupIds([[], []])).toEqual({ ids: f64(), firstRows: f64() });
    expect(groupIds([])).toEqual({ ids: f64(), firstRows: f64() });
    // Past 32 bits, where a narrowed code would be 5 again.
    expect(groupIds([[2 ** 32 + 5, 5, 2 ** 53 - 1]]).ids).toEqual(f64(0, 1, 2));
});

test('groupIds refuses what is no code column', () => {
    const typeErrors: [() => unknown, string][] = [
        [() => groupIds([[1, 2], [1]]), 'groupIds columns differ in length'],
        [() => groupIds(f64(1) as any), 'groupIds takes an array of code columns, got a typed array'],
        [() => groupIds([1, 2] as any), 'a key column is an array or a Float64Array of codes, got number'],
        [
            () => groupIds([BigInt64Array.of(1n)] as any),
            'a key column is an array or a Float64Array of codes, got a typed array',
        ],
        [() => groupIds([['1']] as any), "a key column's code is a number, got string"],
    ];
    for (const [call, message] of typeErrors) {
        expect(call, message).toThrow(TypeError);
        expect(call, message).toThrow(new TypeError(message));
    }
    for (const code of [-1, 0.5, 2 ** 53]) {
        expect(() => groupIds([[code]]), String(code)).toThrow(RangeError);
    }
});

test('a fold of computed values', () => {
    // A NaN is a null.
    expect(foldByGroup(Float64Array.of(2.5, NaN, 1), zeros(3), 1)).toEqual(
        fold([2], [1], [2], [0], Float64Array.of(3.5)),
    );
    // Any byte but 0 marks a value.
    for (const validity of [Uint8Array.of(0, 1), Uint8Array.of(0, 2)]) {
        expect(foldByGroup(BigInt64Array.of(0n, 5n), zeros(2), 1, validity)).toEqual(
            fold([1], [1], [1], [1], BigInt64Array.of(5n)),
        );
    }
    // 2^24 + 1 rounds back to 2^24 in 32 bits.
    expect(foldByGroup(Float32Array.of(2 ** 24, 1, -(2 ** 24)), f64(0, 0, 0), 1)).toEqual(
        fold([3], [0], [2], [0], Float32Array.of(0)),
    );
    // Booleans, of which any byte but 0 is true, and narrow integers have no sum.
    for (const values of [Uint8Array.of(1, 0, 2), Int16Array.of(1, -1, 1), Int32Array.of(1, -1, 1)]) {
        expect(foldByGroup(values, zeros(3), 1)).toEqual(fold([3], [0], [1], [0], null));
    }
    expect(foldByGroup(new Float64Array(0), [], 2)).toEqual(
        fold([0, 0], [0, 0], [-1, -1], [-1, -1], Float64Array.of(0, 0)),
    );
    expect(foldByGroup(new BigInt64Array(0), [], 0)).toEqual(fold([], [], [], [], new BigInt64Array(0)));
});

test('selections of computed values', () => {
    const floats = Float32Array.of(2 ** 24, 1, -(2 ** 24));
    // In row order the 1 is lost to the rounding; listed last, it is kept.
    expect(sumSelections(floats, [0, 1, 2, 0, 2, 1], [0, 3, 6])).toEqual(
        selected([3, 3], [0, 0], Float32Array.of(0, 1)),
    );
    const validity = Uint8Array.of(0, 1, 1);
    expect(sumSelections(floats, f64(2), f64(0, 0, 1), { allBut: true, validity })).toEqual(
        selected([2, 1], [1, 1], Float32Array.of(1 - 2 ** 24, 1)),
    );
    expect(sumSelections(Int32Array.of(1, 2), [1], [0, 1], { allBut: false })).toEqual(selected([1], [0], null));
    expect(sumSelections(floats, [], [0])).toEqual(selected([], [], new Float32Array(0)));
});

test('each of many float selections adds its rows in their order', () => {
    // Enough selections to be summed side by side. 2^24 + 1 rounds back to 2^24
    // in 32 bits, and 2^53 + 1 to 2^53 in 64. The last row is null.
    for (const [floats, large] of [
        [new Float32Array(40), 2 ** 24],
        [new Float64Array(40), 2 ** 53],
    ] as const) {
        floats.set([large, 1, -large, 1]);
        floats[39] = NaN;
        // All but row 0, 1, 2 or 3, and every row, over and over.
        const lists = Array.from({ length: 20 }, (_, i) => (i % 5 < 4 ? [i % 5] : []));
        const offsets = [0];
        for (const list of lists) offsets.push(offsets[offsets.length - 1] + list.length);
        const sums = lists.map((_, i) => [2 - large, 1, large, 0, 1][i % 5]);
        expect(sumSelections(floats, lists.flat(), offsets, { allBut: true })).toEqual(
            selected(
                lists.map((list) => 39 - list.length),
                new Array(20).fill(1),
                floats instanceof Float32Array ? Float32Array.from(sums) : Float64Array.from(sums),
            ),
        );
    }
});

test('an overflow is flagged', () => {
    const most = 2n ** 63n - 1n;
    const over = foldByGroup(BigInt64Array.of(most, 1n, 7n), [0, 0, 1], 2);
    expect([over.sums, over.overflowed]).toEqual([BigInt64Array.of(-(2n ** 63n), 7n), Uint8Array.of(1, 0)]);
    const sums = sumSelections(BigInt64Array.of(most, 1n), [0, 1, 1], [0, 2, 3]);
    expect([sums.sums, sums.overflowed]).toEqual([BigInt64Array.of(-(2n ** 63n), 1n), Uint8Array.of(1, 0)]);
    // The exact sum fits, though a sum on the way to it does not.
    const back = foldByGroup(BigInt64Array.of(most, 1n, -1n), zeros(3), 1);
    expect([back.sums, back.overflowed]).toEqual([BigInt64Array.of(most), Uint8Array.of(0)]);
});

describe.each(ORIGINS)('aggregates of the typed terms, %s', (origin) => {
    let store: VortexRdfStore;
    let dict: TermDict;

    beforeAll(async () => {
        store = await storeOf(TYPED_TERMS, origin);
        dict = store.termDict()!;
    });

    test('a fold of each value column', () => {
        for (const [column, codes, ids, groups, expected] of FOLDS) {
            const got = foldByGroup(dict.valuesOfRange(column, codes), ids, groups);
            expect(got, column).toEqual(expected);
            expect('scale' in got, column).toBe(column === 'decimal');
            // Copies JS owns: a view of wasm memory would have all of it as its buffer.
            for (const array of [got.counts, got.nulls, got.least, got.greatest, got.sums, got.overflowed]) {
                if (array !== null) expect(array.buffer.byteLength, column).toBe(array.byteLength);
            }
        }
    });

    test('selections sum a list or every row but one', () => {
        const ints = dict.valuesOfRange('int', range(14, 20));
        const listed = sumSelections(ints, [0, 2, 2, 5], [0, 2, 3, 4, 4]);
        expect(listed).toEqual(selected([2, 1, 0, 0], [0, 0, 1, 0], BigInt64Array.of(3n, 10n, 0n, 0n)));
        expect('scale' in listed).toBe(false);
        expect(sumSelections(ints, [4, 5, 0], [0, 2, 3, 3], { allBut: true })).toEqual(
            selected([4, 4, 5], [0, 1, 1], BigInt64Array.of(22n, 9007199254741022n, 9007199254741015n)),
        );

        // -0.50 + 1.25, and -0.50 alone, whose high word holds the sign.
        const decimals = dict.valuesOfRange('decimal', range(8, 11));
        expect(sumSelections(decimals, [0, 1, 0], [0, 2, 3])).toEqual({
            ...selected([2, 1], [0, 0], BigInt64Array.of(75n, 0n, -50n, -1n)),
            scale: 2,
        });
    });

    test('a fold refuses a malformed argument', () => {
        const three = BigInt64Array.of(1n, 2n, 3n);
        const ints = dict.valuesOfRange('int', range(14, 20));
        const decimals = dict.valuesOfRange('decimal', range(8, 11));
        const rangeErrors: [() => unknown, string][] = [
            [() => foldByGroup(three, [0, 3, 1], 3), 'row 1 has group id 3, where there are 3 groups'],
            [
                () => sumSelections(ints, [0, 6], [0, 2]),
                'the listed row at position 1 is 6, where the values have 6 rows',
            ],
            [
                () => foldByGroup(new BigInt64Array(0), [], 2 ** 32 - 1),
                'cannot hold the partials of 4294967295 groups',
            ],
            [
                () => foldByGroup(new BigInt64Array(0), [], 2 ** 53 - 1),
                'cannot hold the partials of 9007199254740991 groups',
            ],
            [() => foldByGroup(three, zeros(3), -1), 'groups is an integer from 0 to 2^53 - 1, got -1'],
            [() => foldByGroup(three, zeros(3), 1.5), 'groups is an integer from 0 to 2^53 - 1, got 1.5'],
            [
                () => foldByGroup(three, zeros(3), 2 ** 53),
                'groups is an integer from 0 to 2^53 - 1, got 9007199254740992',
            ],
            [
                () => foldByGroup(three, [0, 2 ** 53, 0], 1),
                'a group id is an integer from 0 to 2^53 - 1, got 9007199254740992',
            ],
            [() => foldByGroup(three, f64(0, 0.5, 0), 1), 'a group id is an integer from 0 to 2^53 - 1, got 0.5'],
            [() => sumSelections(three, [-1], [0, 1]), 'a row is an integer from 0 to 2^53 - 1, got -1'],
            [() => sumSelections(three, [0], [0, 1.5]), 'an offset is an integer from 0 to 2^53 - 1, got 1.5'],
        ];
        const arrays =
            'a Uint8Array, an Int16Array, an Int32Array, a BigInt64Array, a Float32Array or a Float64Array';
        const valuesExpected = `values is a CodeValues, ${arrays}`;
        const listExpected = 'an array or a Float64Array of numbers';
        const both = 'a CodeValues has its own validity: pass none beside it';
        const typeErrors: [() => unknown, string][] = [
            [() => foldByGroup(three, [0, 0], 1), 'the group ids have 2 rows, the values 3'],
            [() => foldByGroup(three, zeros(3), 1, Uint8Array.of(1, 1)), 'the validity has 2 rows, the values 3'],
            [() => sumSelections(three, [], []), 'the offsets are empty: n selections have n + 1 offsets'],
            [() => sumSelections(three, [0], [0, 2]), 'the offsets end at 2, where 1 rows are listed'],
            [
                () => sumSelections(three, [2, 2], [0, 2], { allBut: true }),
                'the listed row at position 1 is not above the one before it, as every row but a list needs',
            ],
            [() => foldByGroup(Uint32Array.of(1) as any, [0], 1), `${valuesExpected}, got a typed array`],
            [() => foldByGroup('1' as any, [0], 1), `${valuesExpected}, got string`],
            [() => foldByGroup([1] as any, [0], 1), `${valuesExpected}, got an array`],
            [() => foldByGroup(null as any, [0], 1), `${valuesExpected}, got null`],
            [() => sumSelections({} as any, [], [0]), 'a value column is a string, got undefined'],
            [
                () => foldByGroup(three, BigInt64Array.of(0n, 0n, 0n) as any, 1),
                `groupIds is ${listExpected}, got a typed array`,
            ],
            [() => foldByGroup(three, ['0', 0, 0] as any, 1), 'a group id is a number, got string'],
            [() => sumSelections(three, 0 as any, [0]), `rows is ${listExpected}, got number`],
            [() => sumSelections(three, [], undefined as any), `offsets is ${listExpected}, got undefined`],
            [() => foldByGroup(three, zeros(3), '1' as any), 'groups is a number, got string'],
            [() => foldByGroup(ints, zeros(6), 1, ints.validity), both],
            [() => sumSelections(ints, [], [0], { validity: ints.validity }), both],
            [() => foldByGroup(three, zeros(3), 1, [1, 1, 1] as any), 'a validity is a Uint8Array, got an array'],
            [
                () => foldByGroup({ ...ints, validity: undefined } as any, zeros(6), 1),
                'a validity is a Uint8Array, got undefined',
            ],
            [
                () => foldByGroup({ ...ints, values: [1] } as any, [0], 1),
                `a CodeValues' values is ${arrays}, got an array`,
            ],
            [
                () => foldByGroup({ ...decimals, values: Float64Array.of(1, 2) } as any, [0], 1),
                "a decimal's values is a BigInt64Array of two words a row, got a typed array",
            ],
            [
                () => foldByGroup({ ...decimals, values: BigInt64Array.of(1n, 0n, 1n) }, [0], 1),
                "a decimal's values have two words a row, got 3 words",
            ],
            [
                () => foldByGroup({ ...decimals, scale: undefined } as any, zeros(3), 1),
                "a decimal's scale is a number, got undefined",
            ],
            [
                () => sumSelections(three, [], [0], { all_but: true } as any),
                'unknown option "all_but": expected allBut or validity',
            ],
            [() => sumSelections(three, [], [0], { allBut: 1 } as any), 'allBut is a boolean, got number'],
            [() => sumSelections(three, [], [0], true as any), 'options must be an object'],
        ];
        for (const [call, message] of rangeErrors) {
            expect(call, message).toThrow(RangeError);
            expect(call, message).toThrow(new RangeError(message));
        }
        for (const [call, message] of typeErrors) {
            expect(call, message).toThrow(TypeError);
            expect(call, message).toThrow(new TypeError(message));
        }
    });

    test('a null validity is an absent one', () => {
        const values: FoldValues = BigInt64Array.of(4n);
        expect(foldByGroup(values, [0], 1, null as any).counts).toEqual(f64(1));
        expect(sumSelections(values, [0], [0, 1], { validity: null } as any).counts).toEqual(f64(1));
    });

    test('bounds and value counts of the typed terms', () => {
        expect(store.matchCodeBounds('o', null, V)).toEqual({ least: 1, greatest: 53 });
        expect(store.matchValueCounts('o', null, V)).toEqual(counted([...span(1, 26), 53], new Array(26).fill(1)));
        const keep = { o: range(14, 19) };
        expect(store.matchCodeBounds('o', null, V, null, null, { keep })).toEqual({ least: 14, greatest: 18 });
        expect(store.matchCodeBounds('s', null, V)).toEqual({ least: 26, greatest: 51 });
        expect(store.matchCodeBounds('p', null, V)).toEqual({ least: 52, greatest: 52 });
        expect(store.matchValueCounts('p', null, V)).toEqual(counted([52], [26]));
    });
});

const INDEXES: IndexType[][] = [[], ['secondary-by-reference'], ['secondary-by-copy']];
const REPEATED = ORIGINS.flatMap((origin) => INDEXES.map((indexes) => ({ origin, indexes })));

describe.each(REPEATED)('aggregates of repeated objects, $origin, indexes $indexes', ({ origin, indexes }) => {
    let store: VortexRdfStore;

    beforeAll(async () => {
        store = await storeOf(REPEATS, origin, { indexes });
    });

    test('bounds and value counts of repeated objects', () => {
        expect(store.matchCodeBounds('o', null, V)).toEqual({ least: 1, greatest: 3 });
        expect(store.matchValueCounts('o', null, V)).toEqual(counted([1, 2, 3], [4, 4, 4]));
        expect(store.matchCodeBounds('s', null, V)).toEqual({ least: 4, greatest: 15 });
        const objects = { keep: { o: range(2, 4) } };
        expect(store.matchCodeBounds('o', null, V, null, null, objects)).toEqual({ least: 2, greatest: 3 });
        expect(store.matchValueCounts('o', null, V, null, null, objects)).toEqual(counted([2, 3], [4, 4]));
        const subjects = { keep: { s: [5, 7] } };
        expect(store.matchValueCounts('o', null, V, null, null, subjects)).toEqual(counted([2, 3], [1, 1]));
        expect(store.matchCodeBounds('o', null, V, null, null, { limit: 0 })).toBeNull();
        expect(store.matchValueCounts('o', null, V, null, null, { limit: 0 })).toEqual(counted([], []));
    });

    test('a sum from the value counts', () => {
        const dict = store.termDict()!;
        const { codes, counts } = store.matchValueCounts('o', null, V);
        const { values } = dict.valuesOfCodes('int', codes);
        expect(values.reduce((sum, value, i) => sum + value * BigInt(counts[i]), 0n)).toBe(12n);

        // The same sum from the rows.
        const rows = dict.valuesOfCodes('int', store.matchCodes(null, V)!.o);
        expect(foldByGroup(rows, zeros(12), 1).sums).toEqual(BigInt64Array.of(12n));
    });
});

test('the reads refuse', async () => {
    const store = await VortexRdfStore.fromString(REPEATS, 'ntriples');
    const strings = await VortexRdfStore.fromString(REPEATS, 'ntriples', { layout: 'default' });
    for (const read of ['matchCodeBounds', 'matchValueCounts'] as const) {
        const typeErrors: [() => unknown, string][] = [
            [() => store[read]('x' as any), 'unknown column "x": expected \'s\', \'p\', \'o\' or \'g\''],
            [() => store[read](undefined as any), 'a column name is a string, got undefined'],
            [() => store[read]('o', null, V, null, null, { column: 'o' } as any), 'unknown option "column"'],
        ];
        for (const [call, message] of typeErrors) {
            expect(call, message).toThrow(TypeError);
            expect(call, message).toThrow(message);
        }
        expect(() => store[read]('o', null, V, null, null, { limit: -1 })).toThrow(RangeError);

        let refusal: unknown;
        try {
            strings[read]('o', null, V);
        } catch (error) {
            refusal = error;
        }
        expect((refusal as Error).constructor).toBe(Error);
        expect((refusal as Error).message).toContain('needs the Dictionary layout');
    }
});
