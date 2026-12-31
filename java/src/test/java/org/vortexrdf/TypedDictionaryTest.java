package org.vortexrdf;

import static org.junit.jupiter.api.Assertions.assertArrayEquals;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertNull;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTimeoutPreemptively;
import static org.junit.jupiter.api.Assertions.assertTrue;

import java.io.IOException;
import java.math.BigDecimal;
import java.nio.ByteBuffer;
import java.nio.ByteOrder;
import java.time.Duration;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.List;
import java.util.Optional;
import java.util.concurrent.Callable;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.Future;
import java.util.stream.IntStream;

import org.junit.jupiter.api.BeforeAll;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.ValueSource;
import org.vortexrdf.Probe.Position;
import org.vortexrdf.TermDictionary.CodeRange;
import org.vortexrdf.TermDictionary.FilteredRanges;

/**
 * A dictionary's type sections, a predicate's code ranges and the value columns through the native library, on the
 * store of core's typed terms (core/src/tests/fixtures/typed-terms.nt). Every literal is worked out by hand from those
 * terms and docs/file-format.md §5.1; core's and Python's tests hold the same.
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

	private static CodeValues range(TermDictionary dict, ValueColumn column, long start, long end) {
		return dict.valuesOfRange(column, CodeRange.of(start, end));
	}

	/** Asserts the column, the number of rows and which of them hold a value. */
	private static void assertRows(ValueColumn column, boolean[] valid, CodeValues got) {
		assertEquals(column, got.column());
		assertEquals(valid.length, got.length());
		assertArrayEquals(valid, got.validity());
		for (int row = 0; row < valid.length; row++) {
			assertEquals(valid[row], got.isValid(row), "row " + row);
		}
	}

	/** Each column reads as the array of its type, a row a code, 0 or false where the term has no value in it. */
	@ParameterizedTest
	@ValueSource(booleans = { false, true })
	void valuesOfARangeAreTheColumns(boolean inMemory) {
		try (VortexRdfStore store = open(inMemory)) {
			TermDictionary dict = store.dictionary().get();
			CodeValues v = range(dict, ValueColumn.BOOLEAN, 5, 8);
			assertRows(ValueColumn.BOOLEAN, new boolean[] { true, true, false }, v);
			assertArrayEquals(new boolean[] { false, true, false }, v.booleans());

			v = range(dict, ValueColumn.INT, 14, 20);
			assertRows(ValueColumn.INT, new boolean[] { true, true, true, true, true, false }, v);
			assertArrayEquals(new long[] { -7, 9, 10, 10, 9007199254740993L, 0 }, v.longs());

			v = range(dict, ValueColumn.DECIMAL, 8, 11);
			assertRows(ValueColumn.DECIMAL, new boolean[] { true, true, true }, v);
			assertArrayEquals(new long[] { -50, -1, 125, 0, 1864712049423024078L, 542 }, v.decimalWords());

			v = range(dict, ValueColumn.DOUBLE, 11, 13);
			assertRows(ValueColumn.DOUBLE, new boolean[] { true, false }, v);
			assertArrayEquals(new double[] { 15.0, 0 }, v.doubles());

			v = range(dict, ValueColumn.FLOAT, 13, 14);
			assertRows(ValueColumn.FLOAT, new boolean[] { true }, v);
			assertArrayEquals(new float[] { 2.5f }, v.floats());

			v = range(dict, ValueColumn.NUMBER, 25, 26);
			assertRows(ValueColumn.NUMBER, new boolean[] { true }, v);
			assertArrayEquals(new double[] { 12.5 }, v.doubles());

			v = range(dict, ValueColumn.DATE, 20, 25);
			assertRows(ValueColumn.DATE, new boolean[] { true, false, true, true, false }, v);
			assertArrayEquals(new int[] { 14050, 0, 14049, 14050, 0 }, v.ints());

			v = range(dict, ValueColumn.DATETIME, 20, 25);
			assertRows(ValueColumn.DATETIME, new boolean[] { false, true, false, false, true }, v);
			assertArrayEquals(new long[] { 0, 1213920000000000L, 0, 0, 1213920000000000L }, v.longs());

			v = range(dict, ValueColumn.TZ_OFFSET, 20, 25);
			assertRows(ValueColumn.TZ_OFFSET, new boolean[] { false, false, true, true, true }, v);
			assertArrayEquals(new short[] { 0, 0, -600, 840, 120 }, v.shorts());
		}
	}

	/** A list's rows are in its order, a repeated code's each time it comes; no codes are no rows. */
	@ParameterizedTest
	@ValueSource(booleans = { false, true })
	void valuesOfCodesFollowTheList(boolean inMemory) {
		try (VortexRdfStore store = open(inMemory)) {
			TermDictionary dict = store.dictionary().get();
			CodeValues v = dict.valuesOfCodes(ValueColumn.INT, new long[] { 18, 14, 18, 19, 0 });
			assertRows(ValueColumn.INT, new boolean[] { true, true, true, false, false }, v);
			assertArrayEquals(new long[] { 9007199254740993L, -7, 9007199254740993L, 0, 0 }, v.longs());

			CodeValues none = dict.valuesOfCodes(ValueColumn.INT, new long[0]);
			assertRows(ValueColumn.INT, new boolean[0], none);
			assertArrayEquals(new long[0], none.longs());
		}
	}

	/** A decimal crosses whole, past 64 bits too, and reads as the exact number at the column's scale. */
	@ParameterizedTest
	@ValueSource(booleans = { false, true })
	void aDecimalIsExact(boolean inMemory) {
		try (VortexRdfStore store = open(inMemory)) {
			CodeValues v = range(store.dictionary().get(), ValueColumn.DECIMAL, 8, 12);
			assertArrayEquals(new long[] { -50, -1, 125, 0, 1864712049423024078L, 542, 0, 0 }, v.decimalWords());
			assertEquals(22, v.precision());
			assertEquals(2, v.scale());
			assertEquals(new BigDecimal("-0.50"), v.decimal(0));
			assertEquals(new BigDecimal("1.25"), v.decimal(1));
			assertEquals(new BigDecimal("99999999999999999999.50"), v.decimal(2));
			assertNull(v.decimal(3)); // a double's code
			assertThrows(IndexOutOfBoundsException.class, () -> v.decimal(4));
			assertThrows(IndexOutOfBoundsException.class, () -> v.isValid(-1));
		}
	}

	/** The low word of a decimal is read as unsigned: its top bit is a digit's, not a sign. */
	@Test
	void aDecimalsLowWordIsUnsigned() {
		long[] words = { -1, 0, Long.MIN_VALUE, -1, 0, Long.MIN_VALUE };
		CodeValues v = CodeValues.read(ValueColumn.DECIMAL,
				new Object[] { words, new boolean[] { true, true, true }, new int[] { 38, 0 } });
		assertEquals(new BigDecimal("18446744073709551615"), v.decimal(0));
		assertEquals(new BigDecimal("-9223372036854775808"), v.decimal(1));
		assertEquals(new BigDecimal("-170141183460469231731687303715884105728"), v.decimal(2));
	}

	/** A column no term of the store fills is null at every row, its decimals of precision 1 and scale 0. */
	@ParameterizedTest
	@ValueSource(booleans = { false, true })
	void aColumnNoTermFillsIsAllNull(boolean inMemory) {
		try (VortexRdfStore store = VortexRdfStoreTest.open("long", inMemory)) {
			CodeValues v = range(store.dictionary().get(), ValueColumn.DECIMAL, 0, 3);
			assertRows(ValueColumn.DECIMAL, new boolean[] { false, false, false }, v);
			assertArrayEquals(new long[6], v.decimalWords());
			assertNull(v.decimal(0));
			assertEquals(1, v.precision());
			assertEquals(0, v.scale());
		}
	}

	/** Asserts that {@code read} is refused as the caller's argument with a message that holds {@code text}. */
	private static void assertRefused(String text, Callable<CodeValues> read) {
		String message = assertThrows(IllegalArgumentException.class, read::call).getMessage();
		assertTrue(message.contains(text), message);
	}

	/** A code outside the dictionary, a reversed range and a negative code are refused; an empty range has no row. */
	@ParameterizedTest
	@ValueSource(booleans = { false, true })
	void valuesRefuseWhatTheDictionaryRefuses(boolean inMemory) {
		try (VortexRdfStore store = open(inMemory)) {
			TermDictionary dict = store.dictionary().get();
			String outside = "code 54 is outside the dictionary (54 terms)";
			assertRefused(outside, () -> dict.valuesOfCodes(ValueColumn.INT, new long[] { 14, 54 }));
			assertRefused(outside, () -> range(dict, ValueColumn.INT, 0, 55));
			assertRefused("the code range 5..3 ends before it starts", () -> range(dict, ValueColumn.INT, 5, 3));
			assertRefused("codes must not be negative: -1",
					() -> dict.valuesOfCodes(ValueColumn.INT, new long[] { 14, -1 }));
			assertRows(ValueColumn.INT, new boolean[0], range(dict, ValueColumn.INT, 54, 54));

			assertThrows(NullPointerException.class, () -> dict.valuesOfCodes(null, new long[0]));
			assertThrows(NullPointerException.class, () -> dict.valuesOfCodes(ValueColumn.INT, null));
			assertThrows(NullPointerException.class, () -> dict.valuesOfRange(null, CodeRange.of(0, 1)));
			assertThrows(NullPointerException.class, () -> dict.valuesOfRange(ValueColumn.INT, null));
		}
	}

	/** A range of more rows than the column's array holds is refused before it is read; one of as many is read. */
	@ParameterizedTest
	@ValueSource(booleans = { false, true })
	void aReadLongerThanAnArrayIsRefused(boolean inMemory) {
		try (VortexRdfStore store = open(inMemory)) {
			TermDictionary dict = store.dictionary().get();
			assertRefused("2147483640 rows of INT, where one read holds at most 2147483639",
					() -> range(dict, ValueColumn.INT, 0, 2147483640L));
			assertRefused("1073741820 rows of DECIMAL, where one read holds at most 1073741819",
					() -> range(dict, ValueColumn.DECIMAL, 0, 1073741820L));
			// The longest reads reach the dictionary, which has no such codes.
			String outside = "Invalid input: code 54 is outside the dictionary (54 terms)";
			assertRefused(outside, () -> range(dict, ValueColumn.INT, 0, 2147483639L));
			assertRefused(outside, () -> range(dict, ValueColumn.DECIMAL, 0, 1073741819L));
		}
	}

	private static void assertOtherColumn(String message, Callable<?> accessor) {
		assertEquals(message, assertThrows(IllegalStateException.class, accessor::call).getMessage());
	}

	/** An accessor of another column's type is refused, naming the column and the accessor that reads it. */
	@ParameterizedTest
	@ValueSource(booleans = { false, true })
	void anAccessorReadsItsColumnsOnly(boolean inMemory) {
		try (VortexRdfStore store = open(inMemory)) {
			TermDictionary dict = store.dictionary().get();
			CodeValues date = range(dict, ValueColumn.DATE, 20, 25);
			String ints = "the values of a DATE column are read with ints(), not ";
			assertOtherColumn(ints + "longs()", date::longs);
			assertOtherColumn(ints + "booleans()", date::booleans);
			assertOtherColumn(ints + "decimalWords()", date::decimalWords);
			assertOtherColumn(ints + "floats()", date::floats);
			assertOtherColumn(ints + "doubles()", date::doubles);
			assertOtherColumn(ints + "shorts()", date::shorts);
			assertOtherColumn(ints + "decimal()", () -> date.decimal(0));
			assertOtherColumn(ints + "precision()", date::precision);
			assertOtherColumn(ints + "scale()", date::scale);
			CodeValues decimal = range(dict, ValueColumn.DECIMAL, 8, 11);
			assertOtherColumn("the values of a DECIMAL column are read with decimalWords(), not longs()",
					decimal::longs);
			assertOtherColumn("the values of a DECIMAL column are read with decimalWords(), not ints()", decimal::ints);
		}
	}

	/** Every column of the enum is one the library reads. */
	@ParameterizedTest
	@ValueSource(booleans = { false, true })
	void everyColumnIsKnownToTheLibrary(boolean inMemory) {
		try (VortexRdfStore store = open(inMemory)) {
			TermDictionary dict = store.dictionary().get();
			for (ValueColumn column : ValueColumn.values()) {
				CodeValues v = range(dict, column, 0, 54);
				assertEquals(column, v.column());
				assertEquals(54, v.length(), column.name());
			}
		}
	}

	/**
	 * Four threads read values and ranges from the file while the store closes under them: every answer is whole, and
	 * each thread is refused once the store is closed. The store closes once every thread has answered, and a thread stops
	 * reading only at a refusal, so all four are reading when it does.
	 */
	@Test
	void aValueReadRacingCloseAnswersOrIsRefused() {
		int readers = 4;
		ExecutorService threads = Executors.newFixedThreadPool(readers, task -> {
			Thread thread = new Thread(task, "value reader");
			thread.setDaemon(true);
			return thread;
		});
		assertTimeoutPreemptively(Duration.ofSeconds(30), () -> {
			VortexRdfStore store = open(false);
			TermDictionary dict = store.dictionary().get();
			CountDownLatch answered = new CountDownLatch(readers);
			Callable<Integer> reader = () -> {
				int answers = 0;
				try {
					while (true) {
						CodeValues v = range(dict, ValueColumn.INT, 14, 20);
						assertRows(ValueColumn.INT, new boolean[] { true, true, true, true, true, false }, v);
						assertArrayEquals(new long[] { -7, 9, 10, 10, 9007199254740993L, 0 }, v.longs());
						assertRanges(List.of(CodeRange.of(8, 10), CodeRange.of(13, 16)),
								List.of(CodeRange.of(0, 1), CodeRange.of(12, 13), CodeRange.of(19, 20)),
								dict.filterRanges(TermPredicate.of("num_lt", "10")));
						if (answers++ == 0) {
							answered.countDown();
						}
					}
				} catch (IllegalStateException refusal) {
					assertEquals("the store is closed", refusal.getMessage());
					return answers;
				} finally {
					answered.countDown(); // a thread that failed is not waited for: its future tells why
				}
			};
			List<Future<Integer>> reads = new ArrayList<>();
			for (int i = 0; i < readers; i++) {
				reads.add(threads.submit(reader));
			}
			answered.await();
			store.close();
			for (Future<Integer> read : reads) {
				assertTrue(read.get() > 0, "a thread was refused before it answered");
			}
		});
		threads.shutdown();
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
		assertThrows(IllegalStateException.class, () -> range(dict, ValueColumn.INT, 14, 20));
		assertThrows(IllegalStateException.class, () -> dict.valuesOfCodes(ValueColumn.INT, new long[] { 14 }));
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
		for (long[] codes : new long[][] { { -1, 1, 1, 0, 0 }, // a negative start
				{ 0, 2, 1, 0, 0 } }) { // valued codes past the section's end
			VortexException fault = assertThrows(VortexException.class,
					() -> TypeSections.read(new Object[] { iri, none, codes }), Arrays.toString(codes));
			assertEquals("sections: section 0's codes " + codes[0] + ", " + codes[1] + ", " + codes[2]
					+ " are no ranges", fault.getMessage());
		}
	}

	/** Values that drift from what the binding reads are its fault, not read as another column's. */
	@Test
	void valuesOfAnotherShapeAreAFault() {
		boolean[] valid = { true };
		int[] shape = { 3, 1 };
		assertEquals(new BigDecimal("0.5"),
				CodeValues.read(ValueColumn.DECIMAL, new Object[] { new long[] { 5, 0 }, valid, shape }).decimal(0));
		for (Object[] answer : new Object[][] { { new long[] { 5 }, valid, shape }, // a word too few
				{ new long[] { 5, 0 }, valid, null }, // no precision and scale
				{ new long[] { 5, 0 }, valid, new int[] { 3 } }, // no scale
				{ new int[] { 5, 0 }, valid, shape } }) { // another array
			assertThrows(VortexException.class, () -> CodeValues.read(ValueColumn.DECIMAL, answer),
					Arrays.deepToString(answer));
		}
		for (Object[] answer : new Object[][] { { new int[] { 5, 0 }, valid, null }, // a value too many
				{ new long[] { 5 }, valid, null }, // another array
				{ null, valid, null }, // no array
				{ new int[] { 5 }, valid, shape } }) { // a precision and scale of no decimal
			assertThrows(VortexException.class, () -> CodeValues.read(ValueColumn.DATE, answer),
					Arrays.deepToString(answer));
		}
	}
}
