// The dictionary's order read through TermDict: its type sections, a
// predicate's verdicts as code ranges, and those ranges as a keep. Every
// literal is worked out by hand from the typed terms' file and
// docs/file-format.md section 5.1; core's `dictionary_handle` tests hold the
// Rust handle to the same ones. A store in JS is always resident, so each
// test reads one built from text and one read back from its bytes.
import { beforeAll, describe, test, expect } from 'vitest';
import { readFileSync } from 'node:fs';
import {
    VortexRdfStore,
    type CodeRange,
    type CodeSelection,
    type FilterRanges,
    type TermClass,
    type TermDict,
    type TermPredicate,
    type TypeSection,
    type ValueColumn,
} from '@vortex-rdf/vortex-rdf-store';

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

const indexes = (sections: TypeSection[]) => sections.map((each) => each.index);
const holds = (ranges: CodeRange[], code: number) => ranges.some(({ start, end }) => start <= code && code < end);

describe.each(['built from text', 'read back from bytes'])('the typed dictionary, %s', (origin) => {
    let store: VortexRdfStore;
    let dict: TermDict;

    beforeAll(async () => {
        const built = await VortexRdfStore.fromString(TYPED_TERMS, 'ntriples');
        store = origin === 'built from text' ? built : await VortexRdfStore.fromBytes(await built.toBytes());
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
});
