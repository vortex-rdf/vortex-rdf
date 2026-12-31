package org.vortexrdf;

import static org.junit.jupiter.api.Assertions.assertArrayEquals;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertThrows;

import java.io.IOException;
import java.nio.ByteBuffer;
import java.nio.ByteOrder;
import java.util.Arrays;
import java.util.List;
import java.util.Optional;
import java.util.stream.IntStream;

import org.junit.jupiter.api.BeforeAll;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.ValueSource;
import org.vortexrdf.Probe.Position;
import org.vortexrdf.TermDictionary.CodeRange;
import org.vortexrdf.TermDictionary.FilteredRanges;

/**
 * A dictionary's type sections and a predicate's code ranges through the native library, on the store of core's typed
 * terms (core/src/tests/fixtures/typed-terms.nt). Every literal is worked out by hand from those terms and
 * docs/file-format.md §5.1; core's and Python's tests hold the same.
 */
class TypedDictionaryTest {
	private static final String XSD = "http://www.w3.org/2001/XMLSchema#";

	/** The predicate of every quad of the store. */
	private static final String V = "<http://ex.org/v>";

	/** Half a surrogate pair, which no tag, datatype or range that crosses can hold. */
	private static final String HALF = "\uD83D";

	@BeforeAll
	static void loadOracle() throws IOException {
		VortexRdfStoreTest.loadOracle();
	}

	private static VortexRdfStore open(boolean inMemory) {
		return VortexRdfStoreTest.open("typed-terms", inMemory);
	}

	/** The section of codes {@code start} to {@code end}, those before {@code valuedEnd} valued. */
	private static TypeSection section(int index, TermClass termClass, String label, List<ValueColumn> columns,
			long start, long end, long valuedEnd, boolean hasLongFractions) {
		return new TypeSection(index, termClass, label, columns, CodeRange.of(start, end),
				CodeRange.of(start, valuedEnd), CodeRange.of(valuedEnd, end), hasLongFractions);
	}

	private static final List<TypeSection> SECTIONS = List.of(
			section(0, TermClass.DEFAULT_GRAPH, "", List.of(), 0, 1, 0, false),
			section(1, TermClass.STRING, "", List.of(), 1, 2, 2, false),
			section(2, TermClass.LANG_STRING, "en", List.of(), 2, 3, 3, false),
			section(3, TermClass.LANG_STRING, "en-gb", List.of(), 3, 4, 4, false),
			section(4, TermClass.LANG_STRING, "ko", List.of(), 4, 5, 5, false),
			section(5, TermClass.BOOLEAN, XSD + "boolean", List.of(ValueColumn.BOOLEAN), 5, 8, 7, false),
			section(6, TermClass.NUMERIC, XSD + "decimal", List.of(ValueColumn.DECIMAL), 8, 11, 11, true),
			section(7, TermClass.NUMERIC, XSD + "double", List.of(ValueColumn.DOUBLE), 11, 13, 12, false),
			section(8, TermClass.NUMERIC, XSD + "float", List.of(ValueColumn.FLOAT), 13, 14, 14, false),
			section(9, TermClass.NUMERIC, XSD + "integer", List.of(ValueColumn.INT), 14, 20, 19, false),
			section(10, TermClass.TEMPORAL, XSD + "date", List.of(ValueColumn.DATE), 20, 21, 21, false),
			section(11, TermClass.TEMPORAL, XSD + "dateTime", List.of(ValueColumn.DATETIME), 21, 22, 22, false),
			section(12, TermClass.TEMPORAL_ZONED, XSD + "date", List.of(ValueColumn.DATE, ValueColumn.TZ_OFFSET), 22, 24,
					24, false),
			section(13, TermClass.TEMPORAL_ZONED, XSD + "dateTime",
					List.of(ValueColumn.DATETIME, ValueColumn.TZ_OFFSET), 24, 25, 25, false),
			section(14, TermClass.DATATYPE, "http://ex.org/USD", List.of(ValueColumn.NUMBER), 25, 26, 26, false),
			section(15, TermClass.IRI, "", List.of(), 26, 53, 53, false),
			section(16, TermClass.BLANK, "", List.of(), 53, 54, 54, false));

	/** The sections come in code order, each field as the terms give it, in a list no caller changes. */
	@ParameterizedTest
	@ValueSource(booleans = { false, true })
	void sectionsAreTheDictionarys(boolean inMemory) {
		try (VortexRdfStore store = open(inMemory)) {
			List<TypeSection> list = store.dictionary().get().sections().list();
			assertEquals(SECTIONS, list);
			assertThrows(UnsupportedOperationException.class, () -> list.remove(0));
			assertEquals(Optional.empty(), list.get(0).column());
			assertEquals(Optional.of(ValueColumn.INT), list.get(9).column());
			assertEquals(Optional.of(ValueColumn.DATE), list.get(12).column());
		}
	}

	private static List<Integer> indexes(List<TypeSection> sections) {
		return sections.stream().map(TypeSection::index).toList();
	}

	/**
	 * The lookups answer the sections of the list. What no section has, a code past the dictionary or a label with half
	 * a surrogate pair, finds none; a language range with one is refused, since it would cross as another range.
	 */
	@ParameterizedTest
	@ValueSource(booleans = { false, true })
	void aSectionIsFoundByCodeLabelClassAndLanguage(boolean inMemory) {
		try (VortexRdfStore store = open(inMemory)) {
			TypeSections sections = store.dictionary().get().sections();
			assertEquals(9, sections.sectionOfCode(18).get().index());
			for (TypeSection section : SECTIONS) {
				for (long code = section.codes().start(); code < section.codes().end(); code++) {
					assertEquals(Optional.of(section), sections.sectionOfCode(code), "code " + code);
				}
			}
			for (long code : new long[] { 54, -1, VortexRdfStore.ABSENT }) {
				assertEquals(Optional.empty(), sections.sectionOfCode(code), "code " + code);
			}
			assertEquals(12, sections.find(TermClass.TEMPORAL_ZONED, XSD + "date").get().index());
			assertEquals(Optional.empty(), sections.find(TermClass.NUMERIC, XSD + "byte"));
			assertEquals(Optional.empty(), sections.find(TermClass.LANG_STRING, HALF));
			assertEquals(List.of(6, 7, 8, 9), indexes(sections.sectionsOfClass(TermClass.NUMERIC)));
			assertEquals(List.of(), sections.sectionsOfClass(TermClass.FOREIGN));

			TypeSections.LangSections en = sections.langRange("en");
			assertEquals(List.of(2, 3), indexes(en.passed()));
			assertEquals(List.of(), en.undecided());
			TypeSections.LangSections any = sections.langRange("*");
			assertEquals(List.of(2, 3, 4), indexes(any.passed()));
			assertEquals(List.of(), any.undecided());
			TypeSections.LangSections extended = sections.langRange("en-*");
			assertEquals(List.of(), extended.passed());
			assertEquals(List.of(2, 3, 4), indexes(extended.undecided()));
			assertThrows(IllegalArgumentException.class, () -> sections.langRange(HALF));

			assertThrows(NullPointerException.class, () -> sections.find(null, ""));
			assertThrows(NullPointerException.class, () -> sections.find(TermClass.IRI, null));
			assertThrows(NullPointerException.class, () -> sections.sectionsOfClass(null));
			assertThrows(NullPointerException.class, () -> sections.langRange(null));
		}
	}

	/** Every class of the enum is one the library names, and every section is of one of them. */
	@ParameterizedTest
	@ValueSource(booleans = { false, true })
	void everyClassIsKnownToTheLibrary(boolean inMemory) {
		try (VortexRdfStore store = open(inMemory)) {
			TypeSections sections = store.dictionary().get().sections();
			int held = 0;
			for (TermClass termClass : TermClass.values()) {
				held += sections.sectionsOfClass(termClass).size();
			}
			assertEquals(17, held);
		}
	}

	private static void assertRanges(List<CodeRange> passed, List<CodeRange> undecided, FilteredRanges got) {
		assertEquals(passed, got.passed());
		assertEquals(undecided, got.undecided());
	}

	/** A predicate's verdicts are the code ranges its terms fill, a conjunction's those of its members combined. */
	@ParameterizedTest
	@ValueSource(booleans = { false, true })
	void filterRangesAreTheDictionarys(boolean inMemory) {
		try (VortexRdfStore store = open(inMemory)) {
			TermDictionary dict = store.dictionary().get();
			assertRanges(List.of(CodeRange.of(8, 10), CodeRange.of(13, 16)),
					List.of(CodeRange.of(0, 1), CodeRange.of(12, 13), CodeRange.of(19, 20)),
					dict.filterRanges(TermPredicate.of("num_lt", "10")));
			assertRanges(List.of(CodeRange.of(13, 14), CodeRange.of(15, 16)),
					List.of(CodeRange.of(0, 1), CodeRange.of(12, 13), CodeRange.of(19, 20)),
					dict.filterRangesAll(List.of(TermPredicate.of("num_ge", "2"), TermPredicate.of("num_lt", "10"))));
			assertRanges(List.of(CodeRange.of(20, 21)), List.of(CodeRange.of(0, 1), CodeRange.of(22, 24)),
					dict.filterRanges(TermPredicate.of("date_ge", "2008-06-20")));
			assertRanges(List.of(CodeRange.of(24, 25)), List.of(CodeRange.of(0, 1), CodeRange.of(21, 22)),
					dict.filterRanges(TermPredicate.of("datetime_eq", "2008-06-20T00:00:00Z")));
			assertRanges(List.of(CodeRange.of(2, 4)), List.of(CodeRange.of(0, 1)),
					dict.filterRanges(TermPredicate.of("lang_matches", "en")));
			assertRanges(List.of(CodeRange.of(26, 52)), List.of(CodeRange.of(0, 26), CodeRange.of(53, 54)),
					dict.filterRanges(TermPredicate.of("strstarts", "\"http://ex.org/s\"").asStr(true)));
		}
	}

	/** What {@code filterCodes} refuses is refused with its message; a conjunction needs a member; nothing may be null. */
	@ParameterizedTest
	@ValueSource(booleans = { false, true })
	void filterRangesRefuseWhatFilterCodesRefuses(boolean inMemory) {
		try (VortexRdfStore store = open(inMemory)) {
			TermDictionary dict = store.dictionary().get();
			TermPredicate lt = TermPredicate.of("num_lt", "10");
			for (TermPredicate refused : List.of(TermPredicate.of("no_such_kind", ""), TermPredicate.of("num_lt", "abc"),
					TermPredicate.of("contains", "\"" + HALF + "\""))) {
				String message = assertThrows(IllegalArgumentException.class,
						() -> dict.filterCodes(refused, new long[0]), refused.kind()).getMessage();
				assertEquals(message, assertThrows(IllegalArgumentException.class, () -> dict.filterRanges(refused),
						refused.kind()).getMessage());
				assertEquals(message, assertThrows(IllegalArgumentException.class,
						() -> dict.filterRangesAll(List.of(lt, refused)), refused.kind()).getMessage());
			}
			assertEquals("Invalid input: filterRangesAll needs at least one predicate",
					assertThrows(IllegalArgumentException.class, () -> dict.filterRangesAll(List.of())).getMessage());
			assertThrows(NullPointerException.class, () -> dict.filterRanges(null));
			assertThrows(NullPointerException.class, () -> dict.filterRangesAll(null));
			assertThrows(NullPointerException.class, () -> dict.filterRangesAll(Arrays.asList(lt, null)));
		}
	}

	/** The passed ranges of a comparison are a keep as they are: no candidate is listed and no term decoded. */
	@ParameterizedTest
	@ValueSource(booleans = { false, true })
	void aFilterIsKeptFromItsRangesAlone(boolean inMemory) {
		try (VortexRdfStore store = open(inMemory)) {
			TermDictionary dict = store.dictionary().get();
			Probe probe = Probe.of(null, V, null, null).keepRanges(Position.OBJECT,
					dict.filterRanges(TermPredicate.of("num_lt", "10")).passed());
			assertEquals(5, store.count(probe));
			ByteBuffer out = ByteBuffer.allocateDirect(26 * VortexRdfStore.ROW_BYTES).order(ByteOrder.nativeOrder());
			int rows = store.matchCodes(probe, out, 26);
			long[] objects = IntStream.range(0, rows).mapToLong(row -> out.getLong(row * VortexRdfStore.ROW_BYTES + 16))
					.sorted().toArray();
			assertArrayEquals(new long[] { 8, 9, 13, 14, 15 }, objects);
			assertArrayEquals(new long[] { 5 }, store.countMany(List.of(probe)));
		}
	}

	/** Ranges out of order, overlapping or of no code keep each of their codes once; no ranges keep no row. */
	@ParameterizedTest
	@ValueSource(booleans = { false, true })
	void aKeepTakesRangesInAnyOrder(boolean inMemory) {
		try (VortexRdfStore store = open(inMemory)) {
			Probe all = Probe.of(null, V, null, null);
			assertEquals(5, store.count(
					all.keepRanges(Position.OBJECT, List.of(CodeRange.of(13, 16), CodeRange.of(8, 10)))));
			assertEquals(5, store.count(all.keepRanges(Position.OBJECT, List.of(CodeRange.of(14, 16),
					CodeRange.of(8, 10), CodeRange.of(20, 20), CodeRange.of(13, 15)))));
			assertEquals(0, store.count(all.keepRanges(Position.OBJECT, List.of())));
		}
	}

	/** The calls that read the store are refused once it is closed; the list was copied out and still answers. */
	@ParameterizedTest
	@ValueSource(booleans = { false, true })
	void aClosedStoreRefusesTheTypedReads(boolean inMemory) {
		VortexRdfStore store = open(inMemory);
		TermDictionary dict = store.dictionary().get();
		TypeSections sections = dict.sections();
		store.close();
		assertThrows(IllegalStateException.class, dict::sections);
		assertThrows(IllegalStateException.class, () -> dict.filterRanges(TermPredicate.of("num_lt", "10")));
		assertThrows(IllegalStateException.class, () -> sections.sectionOfCode(18));
		assertThrows(IllegalStateException.class, () -> sections.find(TermClass.LANG_STRING, "en"));
		assertThrows(IllegalStateException.class, () -> sections.find(TermClass.LANG_STRING, HALF));
		assertThrows(IllegalStateException.class, () -> sections.sectionsOfClass(TermClass.NUMERIC));
		assertThrows(IllegalStateException.class, () -> sections.langRange("en"));
		assertEquals(SECTIONS, sections.list());
	}

	/** An answer that drifts from what the binding reads is its fault, not read as other sections. */
	@Test
	void anAnswerOfAnotherShapeIsAFault() {
		String[] iri = { "iri", "" };
		String[] none = {};
		long[] longs = { 0, 1, 1, 0, 0 };
		assertEquals(List.of(section(0, TermClass.IRI, "", List.of(), 0, 1, 1, false)),
				TypeSections.read(new Object[] { iri, none, longs }));
		for (Object[] answer : new Object[][] { { iri, none, new long[] { 0, 1, 1, 0 } }, // a long too few
				{ iri, none, new long[] { 0, 1, 1, 0, 1 } }, // a column missing
				{ iri, new String[] { "int" }, longs }, // a column of no section
				{ new String[] { "iri" }, none, longs }, // a label missing
				{ new String[] { "literal", "" }, none, longs }, // another class
				{ iri, new String[] { "text" }, new long[] { 0, 1, 1, 0, 1 } } }) { // another column
			assertThrows(VortexException.class, () -> TypeSections.read(answer), Arrays.deepToString(answer));
		}
	}
}
