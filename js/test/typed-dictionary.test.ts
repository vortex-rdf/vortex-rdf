// The dictionary's order and values read through TermDict: its type sections,
// a predicate's verdicts as code ranges, those ranges as a keep, and a value
// column's values by code. Every literal is worked out by hand from the typed
// terms' file and docs/file-format.md section 5.1; core's `dictionary_handle`
// tests hold the Rust handle to the same ones. A store in JS is always
// resident, so each test reads one built from text and one read back from its
// bytes.
import { beforeAll, describe, test, expect } from 'vitest';
import { readFileSync } from 'node:fs';
import {
    VortexRdfStore,
    type CodeRange,
    type CodeSelection,
    type CodeValues,
    type FilterRanges,
    type TermClass,
    type TermDict,
    type TermPredicate,
    type TypeSection,
    type ValueColumn,
} from '@vortex-rdf/vortex-rdf-store';
import { nquadsStore } from './support.js';

const TYPED_TERMS = readFileSync(
    new URL('../../core/src/tests/fixtures/typed-terms.nt', import.meta.url),
    'utf8',
);
const XSD = 'http://www.w3.org/2001/XMLSchema#';
const V = 'http://ex.org/v';

/** The half-open code range `start..end`. */
const range = (start: number, end: number): CodeRange => ({ start, end });

/** A section whose valued codes end at `valuedEnd`, where its tail starts. */
function section(
    index: number,
    termClass: TermClass,
    label: string,
    columns: ValueColumn[],
    [start, end]: [number, number],
    valuedEnd: number,
    hasLongFractions = false,
): TypeSection {
    return {
        index,
        termClass,
        label,
        column: columns[0] ?? null,
        columns,
        codes: range(start, end),
        valued: range(start, valuedEnd),
        tail: range(valuedEnd, end),
        hasLongFractions,
    };
}

const SECTIONS: TypeSection[] = [
    section(0, 'default-graph', '', [], [0, 1], 0),
    section(1, 'string', '', [], [1, 2], 2),
    section(2, 'lang-string', 'en', [], [2, 3], 3),
    section(3, 'lang-string', 'en-gb', [], [3, 4], 4),
    section(4, 'lang-string', 'ko', [], [4, 5], 5),
    section(5, 'boolean', `${XSD}boolean`, ['boolean'], [5, 8], 7),
    section(6, 'numeric', `${XSD}decimal`, ['decimal'], [8, 11], 11, true),
    section(7, 'numeric', `${XSD}double`, ['double'], [11, 13], 12),
    section(8, 'numeric', `${XSD}float`, ['float'], [13, 14], 14),
    section(9, 'numeric', `${XSD}integer`, ['int'], [14, 20], 19),
    section(10, 'temporal', `${XSD}date`, ['date'], [20, 21], 21),
    section(11, 'temporal', `${XSD}dateTime`, ['datetime'], [21, 22], 22),
    section(12, 'temporal-zoned', `${XSD}date`, ['date', 'tz_offset'], [22, 24], 24),
    section(13, 'temporal-zoned', `${XSD}dateTime`, ['datetime', 'tz_offset'], [24, 25], 25),
    section(14, 'datatype', 'http://ex.org/USD', ['number'], [25, 26], 26),
    section(15, 'iri', '', [], [26, 53], 53),
    section(16, 'blank', '', [], [53, 54], 54),
];

/** Each predicate and the ranges it answers. */
const RANGES: [TermPredicate | TermPredicate[], FilterRanges][] = [
    [
        { kind: 'num_lt', arg: '10' },
        { passed: [range(8, 10), range(13, 16)], undecided: [range(0, 1), range(12, 13), range(19, 20)] },
    ],
    [
        [{ kind: 'num_ge', arg: '2' }, { kind: 'num_lt', arg: '10' }],
        { passed: [range(13, 14), range(15, 16)], undecided: [range(0, 1), range(12, 13), range(19, 20)] },
    ],
    [
        { kind: 'date_ge', arg: '2008-06-20' },
        { passed: [range(20, 21)], undecided: [range(0, 1), range(22, 24)] },
    ],
    [
        { kind: 'datetime_eq', arg: '2008-06-20T00:00:00Z' },
        { passed: [range(24, 25)], undecided: [range(0, 1), range(21, 22)] },
    ],
    [
        { kind: 'lang_matches', arg: 'en' },
        { passed: [range(2, 4)], undecided: [range(0, 1)] },
    ],
    [
        { kind: 'strstarts', arg: '"http://ex.org/s"', asStr: true },
        { passed: [range(26, 52)], undecided: [range(0, 26), range(53, 54)] },
    ],
];

/** Each value column over a range of codes. */
const VALUES: [CodeRange, CodeValues][] = [
    [
        range(5, 8),
        { column: 'boolean', length: 3, values: Uint8Array.of(0, 1, 0), validity: Uint8Array.of(1, 1, 0) },
    ],
    [
        range(14, 20),
        {
            column: 'int',
            length: 6,
            values: BigInt64Array.of(-7n, 9n, 10n, 10n, 9007199254740993n, 0n),
            validity: Uint8Array.of(1, 1, 1, 1, 1, 0),
        },
    ],
    [
        range(8, 11),
        {
            column: 'decimal',
            length: 3,
            values: BigInt64Array.of(-50n, -1n, 125n, 0n, 1864712049423024078n, 542n),
            validity: Uint8Array.of(1, 1, 1),
            precision: 22,
            scale: 2,
        },
    ],
    [
        range(11, 13),
        { column: 'double', length: 2, values: Float64Array.of(15, 0), validity: Uint8Array.of(1, 0) },
    ],
    [range(13, 14), { column: 'float', length: 1, values: Float32Array.of(2.5), validity: Uint8Array.of(1) }],
    [range(25, 26), { column: 'number', length: 1, values: Float64Array.of(12.5), validity: Uint8Array.of(1) }],
    [
        range(20, 25),
        {
            column: 'date',
            length: 5,
            values: Int32Array.of(14050, 0, 14049, 14050, 0),
            validity: Uint8Array.of(1, 0, 1, 1, 0),
        },
    ],
    [
        range(20, 25),
        {
            column: 'datetime',
            length: 5,
            values: BigInt64Array.of(0n, 1213920000000000n, 0n, 0n, 1213920000000000n),
            validity: Uint8Array.of(0, 1, 0, 0, 1),
        },
    ],
    [
        range(20, 25),
        {
            column: 'tz_offset',
            length: 5,
            values: Int16Array.of(0, 0, -600, 840, 120),
            validity: Uint8Array.of(0, 0, 1, 1, 1),
        },
    ],
];

const indexes = (sections: TypeSection[]) => sections.map((each) => each.index);
const holds = (ranges: CodeRange[], code: number) => ranges.some(({ start, end }) => start <= code && code < end);

/** A store of the typed terms, built from their text or read back from its bytes. */
async function typedStore(origin: string): Promise<VortexRdfStore> {
    const built = await VortexRdfStore.fromString(TYPED_TERMS, 'ntriples');
    return origin === 'built from text' ? built : await VortexRdfStore.fromBytes(await built.toBytes());
}

describe.each(['built from text', 'read back from bytes'])('the typed dictionary, %s', (origin) => {
    let store: VortexRdfStore;
    let dict: TermDict;

    beforeAll(async () => {
        store = await typedStore(origin);
        dict = store.termDict()!;
    });

    test("sections are the dictionary's", () => {
        expect(dict.sections()).toEqual(SECTIONS);
    });

    test('a section is found by code, label, class and language', () => {
        expect(dict.sectionOfCode(18)).toEqual(SECTIONS[9]);
        expect(dict.sectionOfCode(54)).toBeUndefined();
        expect(dict.sectionOfCode(VortexRdfStore.ABSENT)).toBeUndefined();
        expect(() => dict.sectionOfCode(2 ** 53)).toThrow(RangeError);
        expect(() => dict.sectionOfCode('1' as any)).toThrow(TypeError);

        expect(dict.findSection('temporal-zoned', `${XSD}date`)).toEqual(SECTIONS[12]);
        expect(dict.findSection('numeric', `${XSD}byte`)).toBeUndefined();
        expect(dict.sectionsOfClass('numeric')).toEqual(SECTIONS.slice(6, 10));
        expect(dict.sectionsOfClass('foreign')).toEqual([]);

        // Every class core has: the declared type `TermClass` lists them too.
        const unknown = new TypeError(
            'unknown term class "numbers": expected default-graph, string, lang-string, boolean, numeric, ' +
                'temporal, temporal-zoned, datatype, malformed, iri, blank or foreign',
        );
        expect(() => dict.findSection('numbers' as any, '')).toThrow(unknown);
        expect(() => dict.sectionsOfClass('numbers' as any)).toThrow(unknown);
        expect(() => dict.findSection('numbers' as any, '')).toThrow(TypeError);
        expect(() => dict.sectionsOfClass('numbers' as any)).toThrow(TypeError);

        const languages: [string, number[], number[]][] = [
            ['en', [2, 3], []],
            ['*', [2, 3, 4], []],
            ['en-*', [], [2, 3, 4]],
        ];
        for (const [language, passed, undecided] of languages) {
            const matched = dict.langRange(language);
            expect(indexes(matched.passed), language).toEqual(passed);
            expect(indexes(matched.undecided), language).toEqual(undecided);
        }
        expect(dict.langRange('en').passed).toEqual(SECTIONS.slice(2, 4));
    });

    test('a section lookup refuses an argument that is no string', () => {
        const typeErrors: [() => unknown, string][] = [
            [() => dict.findSection(5 as any, ''), 'a term class is a string, got number'],
            [() => dict.findSection('iri', null as any), "a section's label is a string, got null"],
            [() => dict.findSection('iri', {} as any), "a section's label is a string, got object"],
            [() => dict.sectionsOfClass(null as any), 'a term class is a string, got null'],
            [() => dict.sectionsOfClass(undefined as any), 'a term class is a string, got undefined'],
            [() => dict.langRange(5 as any), 'a language range is a string, got number'],
            [() => dict.langRange([] as any), 'a language range is a string, got an array'],
        ];
        for (const [lookup, message] of typeErrors) {
            expect(lookup, message).toThrow(TypeError);
            expect(lookup, message).toThrow(new TypeError(message));
        }
    });

    test("filterRanges answers the dictionary's ranges", () => {
        for (const [predicate, ranges] of RANGES) {
            expect(dict.filterRanges(predicate), JSON.stringify(predicate)).toEqual(ranges);
        }
    });

    test('a predicate takes the text options', () => {
        const prefix = { kind: 'strstarts', arg: '"http://ex.org/s"' };
        expect(dict.filterRanges({ ...prefix, asStr: true }).passed).toEqual([range(26, 52)]);
        expect(dict.filterRanges(prefix).passed).toEqual([]);

        const upper = dict.filterRanges({ ...prefix, asStr: true, case: 'upper' });
        expect(upper.passed).toEqual([]);
        expect(holds(upper.undecided, 26)).toBe(true);

        // A pattern's texts are read, so the ranges leave them undecided.
        const flagged = dict.filterRanges({ kind: 'regex', arg: '^ABC$', flags: 'i' });
        expect(holds(flagged.undecided, 1)).toBe(true);
    });

    test('a malformed predicate throws a TypeError', () => {
        const bad: [unknown, RegExp][] = [
            [{ kind: 'num_about', arg: '5' }, /num_about/],
            [{ kind: 'num_lt', arg: 'abc' }, /abc/],
            [{ kind: 'num_lt', arg: '5', flags: 'i' }, /flags apply to the regex kind/],
            [[], /filterRanges needs at least one predicate/],
            [null, /a predicate must be an object/],
            ['num_lt', /a predicate must be an object/],
            [[{ kind: 'num_lt', arg: '5' }, 'num_lt'], /a predicate must be an object/],
            [{ kind: 'num_lt' }, /a predicate's arg is a string, got undefined/],
            [{ arg: '10' }, /a predicate's kind is a string, got undefined/],
            [{ kind: 'num_lt', arg: 10 }, /a predicate's arg is a string, got number/],
            [{ kind: 'regex', arg: 'a', flags: 1 }, /a predicate's flags is a string, got number/],
            [{ kind: 'contains', arg: '"a"', case: 'title' }, /'lower' or 'upper', got "title"/],
            [{ kind: 'contains', arg: '"a"', case: 1 }, /'lower' or 'upper', got number/],
            [{ kind: 'contains', arg: '"a"', asStr: 1 }, /a predicate's asStr is a boolean, got number/],
            [
                { kind: 'num_lt', arg: '5', as_str: true },
                /unknown predicate key "as_str": expected kind, arg, flags, case or asStr/,
            ],
        ];
        for (const [predicate, message] of bad) {
            const name = JSON.stringify(predicate);
            expect(() => dict.filterRanges(predicate as TermPredicate), name).toThrow(TypeError);
            expect(() => dict.filterRanges(predicate as TermPredicate), name).toThrow(message);
        }
    });

    test('a filter is kept from its ranges alone', () => {
        const { passed } = dict.filterRanges({ kind: 'num_lt', arg: '10' });
        const keep = { o: passed };
        const kept = store.matchCodes(null, V, null, null, { keep })!.o;
        expect([...kept].sort((a, b) => a - b)).toEqual([8, 9, 13, 14, 15]);
        expect(store.countQuads(null, V, null, null, { keep })).toBe(5);
        expect(store.countQuadsMany([{ p: V, keep }])[0]).toBe(5);
        expect(store.getQuads(null, V, null, null, { keep })).toHaveLength(5);
    });

    test('a keep takes ranges in any order', () => {
        const keeps: [CodeSelection, number][] = [
            [[range(13, 16), range(8, 10)], 5],
            [[range(8, 9), range(8, 10), range(13, 16), range(20, 20)], 5],
            [[], 0],
            [[range(5, 5)], 0],
        ];
        for (const [o, count] of keeps) {
            expect(store.countQuads(null, V, null, null, { keep: { o } }), JSON.stringify(o)).toBe(count);
        }
    });

    test("values of a range are the column's", () => {
        for (const [codes, expected] of VALUES) {
            const read = dict.valuesOfRange(expected.column, codes);
            expect(read, expected.column).toEqual(expected);
            expect('precision' in read, expected.column).toBe(expected.column === 'decimal');
            expect('scale' in read, expected.column).toBe(expected.column === 'decimal');
            // Copies JS owns: a view of wasm memory would have all of it as its buffer.
            expect(read.values.buffer.byteLength, expected.column).toBe(read.values.byteLength);
            expect(read.validity.buffer.byteLength, expected.column).toBe(read.length);
        }
    });

    test('the declared type follows from the column', () => {
        const offsets: Int16Array = dict.valuesOfRange('tz_offset', range(22, 24)).values;
        expect(offsets).toEqual(Int16Array.of(-600, 840));
        const ints = dict.valuesOfRange('int', range(14, 15));
        // @ts-expect-error: only the decimal column has a precision.
        expect(ints.precision).toBeUndefined();
    });

    test('int values past 2^53 are exact', () => {
        const values: BigInt64Array = dict.valuesOfRange('int', { start: 14, end: 20 }).values;
        expect(values).toEqual(BigInt64Array.of(-7n, 9n, 10n, 10n, 9007199254740993n, 0n));
    });

    test('values of codes follow the list', () => {
        const codes = [18, 14, 18, 19, 0];
        for (const list of [codes, Float64Array.from(codes)]) {
            expect(dict.valuesOfCodes('int', list)).toEqual({
                column: 'int',
                length: 5,
                values: BigInt64Array.of(9007199254740993n, -7n, 9007199254740993n, 0n, 0n),
                validity: Uint8Array.of(1, 1, 1, 0, 0),
            });
        }
        expect(dict.valuesOfCodes('int', [])).toEqual({
            column: 'int',
            length: 0,
            values: new BigInt64Array(0),
            validity: new Uint8Array(0),
        });
    });

    test('a decimal is exact past 64 bits', () => {
        const { values, precision, scale } = dict.valuesOfRange('decimal', range(8, 11));
        expect(values).toEqual(BigInt64Array.of(-50n, -1n, 125n, 0n, 1864712049423024078n, 542n));
        expect([precision, scale]).toEqual([22, 2]);
        expect((values[5] << 64n) | BigInt.asUintN(64, values[4])).toBe(9999999999999999999950n);
        expect((values[1] << 64n) | BigInt.asUintN(64, values[0])).toBe(-50n);
    });

    test('values refuse what the dictionary refuses', () => {
        const outside = 'Invalid input: code 54 is outside the dictionary (54 terms)';
        const columns = 'boolean, int, decimal, float, double, number, datetime, date or tz_offset';
        const listExpected = 'valuesOfCodes takes an array or a Float64Array of codes';
        const rangeExpected =
            'valuesOfRange takes a code range ({ start, end }, the half-open codes start <= code < end)';
        const typeErrors: [() => unknown, string][] = [
            [() => dict.valuesOfCodes('int', [54]), outside],
            [() => dict.valuesOfRange('int', range(0, 55)), outside],
            [() => dict.valuesOfRange('int', range(5, 3)), 'Invalid input: the code range 5..3 ends before it starts'],
            [() => dict.valuesOfCodes('ints' as any, [18]), `unknown value column "ints": expected ${columns}`],
            [() => dict.valuesOfRange('ints' as any, range(14, 20)), `unknown value column "ints": expected ${columns}`],
            [() => dict.valuesOfCodes(5 as any, [18]), 'a value column is a string, got number'],
            [() => dict.valuesOfRange(undefined as any, range(14, 20)), 'a value column is a string, got undefined'],
            [() => dict.valuesOfCodes(null as any, [18]), 'a value column is a string, got null'],
            [() => dict.valuesOfCodes('int', ['1'] as any), "a value read's code is a number, got string"],
            [() => dict.valuesOfCodes('int', Uint32Array.of(18) as any), `${listExpected}, got a typed array`],
            [() => dict.valuesOfCodes('int', new DataView(new ArrayBuffer(8)) as any), `${listExpected}, got a DataView`],
            [() => dict.valuesOfCodes('int', '18' as any), `${listExpected}, got string`],
            [() => dict.valuesOfCodes('int', null as any), `${listExpected}, got null`],
            [() => dict.valuesOfCodes('int', range(14, 20) as any), `${listExpected}, got object`],
            [
                () => dict.valuesOfRange('int', { start: 14 } as any),
                "a value read's range has a start and an end: { start, end }",
            ],
            [
                () => dict.valuesOfRange('int', { start: 14, stop: 20 } as any),
                'unknown value read\'s range key "stop": expected start or end',
            ],
            [
                () => dict.valuesOfRange('int', { start: '14', end: 20 } as any),
                "a value read's code is a number, got string",
            ],
            [() => dict.valuesOfRange('int', [14, 20] as any), `${rangeExpected}, got an array`],
            [() => dict.valuesOfRange('int', 14 as any), `${rangeExpected}, got number`],
        ];
        for (const [read, message] of typeErrors) {
            expect(read, message).toThrow(TypeError);
            expect(read, message).toThrow(new TypeError(message));
        }

        for (const code of [2 ** 53, -1, 1.5]) {
            expect(() => dict.valuesOfCodes('int', [code]), String(code)).toThrow(RangeError);
            expect(() => dict.valuesOfCodes('int', Float64Array.of(code)), String(code)).toThrow(RangeError);
        }
        expect(() => dict.valuesOfRange('int', { start: 0, end: 2 ** 53 + 2 })).toThrow(RangeError);

        // An empty range at the dictionary's end is no error.
        expect(dict.valuesOfRange('int', range(54, 54)).length).toBe(0);
    });

    test('the reads outlive the store', async () => {
        const freed = await typedStore(origin);
        const outliving = freed.termDict()!;
        freed.free();
        expect(outliving.sections()).toEqual(SECTIONS);
        for (const [predicate, ranges] of RANGES) {
            expect(outliving.filterRanges(predicate), JSON.stringify(predicate)).toEqual(ranges);
        }
        for (const [codes, expected] of VALUES) {
            expect(outliving.valuesOfRange(expected.column, codes), expected.column).toEqual(expected);
        }
        expect(outliving.valuesOfCodes('int', [18]).values).toEqual(BigInt64Array.of(9007199254740993n));
        outliving.free();
    });
});

test('a column no term fills is all null', async () => {
    const dict = (await nquadsStore()).termDict()!;
    expect(dict.valuesOfCodes('decimal', [0, 1])).toEqual({
        column: 'decimal',
        length: 2,
        values: BigInt64Array.of(0n, 0n, 0n, 0n),
        validity: Uint8Array.of(0, 0),
        precision: 1,
        scale: 0,
    });
});
