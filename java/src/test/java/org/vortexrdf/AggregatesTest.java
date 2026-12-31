package org.vortexrdf;

import static org.junit.jupiter.api.Assertions.assertArrayEquals;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

import java.io.IOException;
import java.math.BigDecimal;
import java.util.Optional;

import org.junit.jupiter.api.BeforeAll;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.function.Executable;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.ValueSource;
import org.vortexrdf.TermDictionary.CodeRange;

/**
 * The kernels of a grouped aggregate through the native library: the group ids of key columns, the fold of values by
 * them and the sums over row selections. The rules are core's; these tests pin what crosses: every type of values in,
 * every partial and sum out, and the refusals. The values read are those of core's typed terms
 * (core/src/tests/fixtures/typed-terms.nt), and every literal is worked out by hand from them; Python's tests hold the
 * same.
 */
class AggregatesTest {
	/** The least and the greatest row of a group with no value. */
	private static final long NO_ROW = -1;

	@BeforeAll
	static void loadOracle() throws IOException {
		VortexRdfStoreTest.loadOracle();
	}

	private static VortexRdfStore open(boolean inMemory) {
		return VortexRdfStoreTest.open("typed-terms", inMemory);
	}

	private static CodeValues range(VortexRdfStore store, ValueColumn column, long start, long end) {
		return store.dictionary().get().valuesOfRange(column, CodeRange.of(start, end));
	}

	private static long[] longs(long... longs) {
		return longs;
	}

	private static void assertGroups(long[] ids, long[] firstRows, GroupIds got) {
		assertArrayEquals(ids, got.ids());
		assertArrayEquals(firstRows, got.firstRows());
		assertEquals(firstRows.length, got.groups());
	}

	/** Asserts a fold's partials but its sums, of which none is wrapped. */
	private static void assertFold(long[] counts, long[] nulls, long[] least, long[] greatest, GroupFold got) {
		assertArrayEquals(counts, got.counts());
		assertArrayEquals(nulls, got.nulls());
		assertArrayEquals(least, got.least());
		assertArrayEquals(greatest, got.greatest());
		assertArrayEquals(new boolean[counts.length], got.overflowed());
		assertEquals(counts.length, got.length());
	}

	/** Asserts the partials of selections but their sums, of which none is wrapped. */
	private static void assertSelections(long[] counts, long[] nulls, SelectionSums got) {
		assertArrayEquals(counts, got.counts());
		assertArrayEquals(nulls, got.nulls());
		assertArrayEquals(new boolean[counts.length], got.overflowed());
		assertEquals(counts.length, got.length());
	}

	/** Groups are numbered as first seen, by every key column at once; a negative code is a group as any other. */
	@Test
	void groupIdsNumberTheGroupsAsFirstSeen() {
		long[] column = { 5, 3, 5, 9, 3, 5 };
		assertGroups(longs(0, 1, 0, 2, 1, 0), longs(0, 1, 3), Columns.groupIds(column));
		assertGroups(longs(0, 1, 2, 3, 1, 0), longs(0, 1, 2, 3),
				Columns.groupIds(column, longs(1, 1, 2, 1, 1, 1)));
		assertGroups(longs(0, 1, 0, 2), longs(0, 1, 3), Columns.groupIds(longs(-1, 7, -1, Long.MIN_VALUE)));
		assertGroups(longs(), longs(), Columns.groupIds());
		assertGroups(longs(), longs(), Columns.groupIds(longs(), longs()));
		assertRefused("groupIds columns differ in length", () -> Columns.groupIds(longs(1, 2), longs(1)));
	}

	/** Each value column folds in its own type; a group with no value has no least and no greatest row. */
	@ParameterizedTest
	@ValueSource(booleans = { false, true })
	void aFoldOfEachValueColumn(boolean inMemory) {
		try (VortexRdfStore store = open(inMemory)) {
			GroupFold fold = Columns.foldByGroup(range(store, ValueColumn.INT, 14, 20), longs(0, 1, 0, 1, 0, 1), 3);
			assertFold(longs(3, 2, 0), longs(0, 1, 0), longs(0, 1, NO_ROW), longs(4, 3, NO_ROW), fold);
			assertArrayEquals(longs(9007199254740996L, 19, 0), fold.sums().get().longs());
			assertEquals(3, fold.sums().get().length());

			fold = Columns.foldByGroup(range(store, ValueColumn.DECIMAL, 8, 11), new long[3], 1);
			assertFold(longs(3), longs(0), longs(0), longs(2), fold);
			ValueSums decimals = fold.sums().get();
			assertArrayEquals(longs(1864712049423024153L, 542), decimals.decimalWords());
			assertEquals(new BigDecimal("100000000000000000000.25"), decimals.decimal(0));
			assertEquals(2, decimals.scale());
			assertEquals(1, decimals.length());
			assertThrows(IndexOutOfBoundsException.class, () -> decimals.decimal(1));

			fold = Columns.foldByGroup(range(store, ValueColumn.BOOLEAN, 5, 8), new long[3], 1);
			assertFold(longs(2), longs(1), longs(0), longs(1), fold);
			assertEquals(Optional.empty(), fold.sums());

			fold = Columns.foldByGroup(range(store, ValueColumn.DATE, 20, 25), new long[5], 1);
			assertFold(longs(3), longs(2), longs(2), longs(0), fold);
			assertEquals(Optional.empty(), fold.sums());

			fold = Columns.foldByGroup(range(store, ValueColumn.TZ_OFFSET, 20, 25), new long[5], 1);
			assertFold(longs(3), longs(2), longs(2), longs(3), fold);
			assertEquals(Optional.empty(), fold.sums());

			fold = Columns.foldByGroup(range(store, ValueColumn.DATETIME, 20, 25), new long[5], 1);
			assertFold(longs(2), longs(3), longs(1), longs(1), fold);
			assertArrayEquals(longs(2427840000000000L), fold.sums().get().longs());

			fold = Columns.foldByGroup(range(store, ValueColumn.DOUBLE, 11, 13), new long[2], 1);
			assertFold(longs(1), longs(1), longs(0), longs(0), fold);
			assertArrayEquals(new double[] { 15.0 }, fold.sums().get().doubles());

			fold = Columns.foldByGroup(range(store, ValueColumn.FLOAT, 13, 14), new long[1], 1);
			assertFold(longs(1), longs(0), longs(0), longs(0), fold);
			assertArrayEquals(new float[] { 2.5f }, fold.sums().get().floats());
		}
	}

	/** Computed values fold from their arrays: a NaN and a row the validity marks are null, and a float adds as one. */
	@Test
	void aFoldOfComputedValues() {
		GroupFold fold = Columns.foldByGroup(new double[] { 2.5, Double.NaN, 1.0 }, null, new long[3], 1);
		assertFold(longs(2), longs(1), longs(2), longs(0), fold);
		assertArrayEquals(new double[] { 3.5 }, fold.sums().get().doubles());

		fold = Columns.foldByGroup(longs(0, 5), new boolean[] { false, true }, new long[2], 1);
		assertFold(longs(1), longs(1), longs(1), longs(1), fold);
		assertArrayEquals(longs(5), fold.sums().get().longs());

		// 2^24 + 1 rounds back to 2^24 in 32 bits.
		fold = Columns.foldByGroup(new float[] { 16777216f, 1f, -16777216f }, null, new long[3], 1);
		assertFold(longs(3), longs(0), longs(2), longs(0), fold);
		assertArrayEquals(new float[] { 0f }, fold.sums().get().floats());

		fold = Columns.foldByGroup(new double[0], null, new long[0], 2);
		assertFold(longs(0, 0), longs(0, 0), longs(NO_ROW, NO_ROW), longs(NO_ROW, NO_ROW), fold);
		assertArrayEquals(new double[2], fold.sums().get().doubles());

		fold = Columns.foldByGroup(new long[0], null, new long[0], 0);
		assertFold(longs(), longs(), longs(), longs(), fold);
		assertEquals(0, fold.sums().get().length());
	}

	/** A selection is the rows it lists, each as often as it is listed, or every row but them. */
	@ParameterizedTest
	@ValueSource(booleans = { false, true })
	void selectionsSumAListOrEveryRowButOne(boolean inMemory) {
		try (VortexRdfStore store = open(inMemory)) {
			CodeValues ints = range(store, ValueColumn.INT, 14, 20);
			SelectionSums listed = Columns.sumSelections(ints, longs(0, 2, 2, 5), longs(0, 2, 3, 4, 4), false);
			assertSelections(longs(2, 1, 0, 0), longs(0, 0, 1, 0), listed);
			assertArrayEquals(longs(3, 10, 0, 0), listed.sums().get().longs());

			SelectionSums others = Columns.sumSelections(ints, longs(4, 5, 0), longs(0, 2, 3, 3), true);
			assertSelections(longs(4, 4, 5), longs(0, 1, 1), others);
			assertArrayEquals(longs(22, 9007199254741022L, 9007199254741015L), others.sums().get().longs());

			CodeValues decimals = range(store, ValueColumn.DECIMAL, 8, 11);
			SelectionSums decimal = Columns.sumSelections(decimals, longs(0, 1), longs(0, 2), false);
			assertSelections(longs(2), longs(0), decimal);
			assertEquals(new BigDecimal("0.75"), decimal.sums().get().decimal(0));

			CodeValues dates = range(store, ValueColumn.DATE, 20, 25);
			SelectionSums date = Columns.sumSelections(dates, longs(0, 1), longs(0, 2), false);
			assertSelections(longs(1), longs(1), date);
			assertEquals(Optional.empty(), date.sums());
		}
	}

	/** Selections of computed values add in the order listed, or every row but the listed in row order. */
	@Test
	void selectionsOfComputedValues() {
		float[] floats = { 16777216f, 1f, -16777216f };
		// In row order the 1 is lost to the rounding; listed last, it is kept.
		SelectionSums sums = Columns.sumSelections(floats, null, longs(0, 1, 2, 0, 2, 1), longs(0, 3, 6), false);
		assertSelections(longs(3, 3), longs(0, 0), sums);
		assertArrayEquals(new float[] { 0f, 1f }, sums.sums().get().floats());
		sums = Columns.sumSelections(floats, new boolean[] { false, true, true }, longs(2), longs(0, 0, 1), true);
		assertSelections(longs(2, 1), longs(1, 1), sums);
		assertArrayEquals(new float[] { -16777215f, 1f }, sums.sums().get().floats());

		double[] doubles = { 2.5, Double.NaN, 1.0 };
		sums = Columns.sumSelections(doubles, new boolean[] { true, true, false }, longs(0, 1, 2), longs(0, 3), false);
		assertSelections(longs(1), longs(2), sums);
		assertArrayEquals(new double[] { 2.5 }, sums.sums().get().doubles());

		sums = Columns.sumSelections(longs(0, 5), new boolean[] { false, true }, longs(0), longs(0, 0, 1), true);
		assertSelections(longs(1, 1), longs(1, 0), sums);
		assertArrayEquals(longs(5, 5), sums.sums().get().longs());
	}

	/** An integer sum is flagged where the exact one does not fit, not where a sum on the way to it does not. */
	@Test
	void anOverflowIsFlagged() {
		long[] over = { Long.MAX_VALUE, 1 };
		GroupFold fold = Columns.foldByGroup(over, null, new long[2], 1);
		assertArrayEquals(longs(Long.MIN_VALUE), fold.sums().get().longs());
		assertArrayEquals(new boolean[] { true }, fold.overflowed());
		SelectionSums sums = Columns.sumSelections(over, null, longs(0, 1, 1), longs(0, 2, 3), false);
		assertArrayEquals(longs(Long.MIN_VALUE, 1), sums.sums().get().longs());
		assertArrayEquals(new boolean[] { true, false }, sums.overflowed());

		long[] back = { Long.MAX_VALUE, 1, -1 };
		fold = Columns.foldByGroup(back, null, new long[3], 1);
		assertArrayEquals(longs(Long.MAX_VALUE), fold.sums().get().longs());
		assertArrayEquals(new boolean[] { false }, fold.overflowed());
	}

	/** Asserts that {@code call} is refused as the caller's argument with a message that ends with {@code text}. */
	private static void assertRefused(String text, Executable call) {
		String message = assertThrows(IllegalArgumentException.class, call).getMessage();
		assertTrue(message.endsWith(text), message);
	}

	/** What core refuses is the caller's argument, with core's text; a number of groups below 0 is refused by Java. */
	@Test
	void foldsRefuseWhatCoreRefuses() {
		long[] three = { 1, 2, 3 };
		assertRefused("row 1 has group id 3, where there are 3 groups",
				() -> Columns.foldByGroup(three, null, longs(0, 3, 1), 3));
		boolean[] two = { true, true };
		assertRefused("the validity has 2 rows, the values 3", () -> Columns.foldByGroup(three, two, new long[3], 1));
		assertRefused("the validity has 2 rows, the values 3",
				() -> Columns.sumSelections(three, two, longs(0), longs(0, 1), false));
		assertRefused("the offset at position 2 is below the one before it",
				() -> Columns.sumSelections(three, null, longs(0, 1), longs(0, 2, 1, 2), false));
		assertRefused("the listed row at position 1 is not above the one before it, as every row but a list needs",
				() -> Columns.sumSelections(three, null, longs(2, 2), longs(0, 2), true));
		assertRefused("groups must not be negative: -1", () -> Columns.foldByGroup(three, null, new long[3], -1));
	}

	/** A null argument but the validity, which may be left out, is refused. */
	@Test
	void aNullArgumentIsRefused() {
		long[] none = {};
		assertThrows(NullPointerException.class, () -> Columns.groupIds((long[][]) null));
		assertThrows(NullPointerException.class, () -> Columns.groupIds(none, null));
		assertThrows(NullPointerException.class, () -> Columns.foldByGroup(null, none, 0));
		assertThrows(NullPointerException.class, () -> Columns.foldByGroup((long[]) null, null, none, 0));
		assertThrows(NullPointerException.class, () -> Columns.foldByGroup((float[]) null, null, none, 0));
		assertThrows(NullPointerException.class, () -> Columns.foldByGroup((double[]) null, null, none, 0));
		assertThrows(NullPointerException.class, () -> Columns.foldByGroup(none, null, null, 0));
		long[] offsets = { 0 };
		assertThrows(NullPointerException.class, () -> Columns.sumSelections(null, none, offsets, false));
		assertThrows(NullPointerException.class,
				() -> Columns.sumSelections((long[]) null, null, none, offsets, false));
		assertThrows(NullPointerException.class,
				() -> Columns.sumSelections((float[]) null, null, none, offsets, false));
		assertThrows(NullPointerException.class,
				() -> Columns.sumSelections((double[]) null, null, none, offsets, false));
		assertThrows(NullPointerException.class, () -> Columns.sumSelections(none, null, null, offsets, false));
		assertThrows(NullPointerException.class, () -> Columns.sumSelections(none, null, none, null, false));
	}

	private static void assertOtherType(String message, Executable accessor) {
		assertEquals(message, assertThrows(IllegalStateException.class, accessor).getMessage());
	}

	/** An accessor of another type's sums is refused, naming the one that reads them. */
	@Test
	void anotherTypesSumsAreRefused() {
		ValueSums floats = Columns.foldByGroup(new float[] { 1f }, null, new long[1], 1).sums().get();
		assertOtherType("these sums are read with floats(), not longs()", floats::longs);
		assertOtherType("these sums are read with floats(), not doubles()", floats::doubles);
		assertOtherType("these sums are read with floats(), not decimalWords()", floats::decimalWords);
		assertOtherType("these sums are read with floats(), not decimal()", () -> floats.decimal(0));
		assertOtherType("these sums are read with floats(), not scale()", floats::scale);
		ValueSums longs = Columns.foldByGroup(longs(1), null, new long[1], 1).sums().get();
		assertOtherType("these sums are read with longs(), not floats()", longs::floats);
		assertOtherType("these sums are read with longs(), not decimalWords()", longs::decimalWords);
	}

	/** A kind no values have, values of another kind and half a decimal are the binding's faults, not the caller's. */
	@Test
	void whatTheJavaSideNeverSendsIsAFault() {
		long[] none = {};
		for (int kind : new int[] { -1, 7 }) {
			String message = assertThrows(VortexException.class, () -> Native.foldByGroup(none, kind, null, none, 0))
					.getMessage();
			assertEquals("malformed values of a fold", message);
		}
		int decimals = CodeValues.Rows.DECIMAL_WORDS.kind();
		String message = assertThrows(VortexException.class,
				() -> Native.sumSelections(new long[3], decimals, null, none, new long[1], false)).getMessage();
		assertEquals("malformed values of a fold", message);
		assertThrows(VortexException.class, () -> Native.foldByGroup(new int[0], decimals, null, none, 0));
	}
}
