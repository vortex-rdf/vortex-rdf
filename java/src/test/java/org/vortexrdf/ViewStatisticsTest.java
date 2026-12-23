package org.vortexrdf;

import static org.junit.jupiter.api.Assertions.assertArrayEquals;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertNotEquals;
import static org.junit.jupiter.api.Assertions.assertNull;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

import java.io.IOException;
import java.util.List;
import java.util.concurrent.CancellationException;
import java.util.stream.Collectors;

import org.junit.jupiter.api.BeforeAll;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.ValueSource;

import org.vortexrdf.Probe.Position;
import org.vortexrdf.ViewStatistics.CountHint;

/**
 * {@code viewStatistics}: a probe's row-count hint and each position's distinct-count hint as the Java side reads them
 * back, {@code null} where the store keeps none. The engine's tests (tests/engine.rs) check every probe on every build
 * against core's statistics.
 */
class ViewStatisticsTest {
	private static final CountHint[] NONE = new CountHint[4];

	@BeforeAll
	static void loadOracle() throws IOException {
		VortexRdfStoreTest.loadOracle();
	}

	private static CountHint exact(long count) {
		return new CountHint(count, count);
	}

	/** The oracle's quads whose predicate is the first quad's. */
	private static List<String[]> firstPredicate() {
		String p = VortexRdfStoreTest.quads.get(0)[1];
		return VortexRdfStoreTest.quads.stream().filter(q -> q[1].equals(p)).collect(Collectors.toList());
	}

	private static long distinct(List<String[]> quads, int position) {
		return quads.stream().map(q -> q[position]).distinct().count();
	}

	@ParameterizedTest
	@ValueSource(booleans = { false, true })
	void aPredicateAnIndexServesCountsItsRowsSubjectsAndObjects(boolean inMemory) {
		List<String[]> quads = firstPredicate();
		String p = quads.get(0)[1];
		try (VortexRdfStore store = VortexRdfStoreTest.open("copy", inMemory)) {
			ViewStatistics v = store.viewStatistics(null, p, null, null);
			assertEquals(exact(quads.size()), v.rows());
			assertArrayEquals(new CountHint[] { exact(distinct(quads, 0)), null, exact(distinct(quads, 2)), null },
					v.distinctCounts());
			assertEquals(v, store.viewStatistics(Probe.of(null, p, null, null)));
			assertEquals(v.hashCode(), store.viewStatistics(Probe.of(null, p, null, null)).hashCode());
		}
	}

	@ParameterizedTest
	@ValueSource(booleans = { false, true })
	void aWindowBoundsTheRowsAndTheirDistinctTerms(boolean inMemory) {
		List<String[]> quads = firstPredicate();
		assertTrue(quads.size() > 1, "the window holds part of the predicate's quads");
		try (VortexRdfStore store = VortexRdfStoreTest.open("copy", inMemory)) {
			ViewStatistics v = store.viewStatistics(Probe.of(null, quads.get(0)[1], null, null).limit(1));
			assertEquals(1, v.rows().upperBound());
			CountHint subjects = v.distinctCounts()[0];
			assertNull(subjects.exact(), "a bound only: the window holds one of the predicate's quads");
			assertEquals(1, subjects.upperBound());
		}
	}

	@ParameterizedTest
	@ValueSource(booleans = { false, true })
	void aKeepOnlyAScanAnswersWaitsAndBoundsTheRows(boolean inMemory) {
		List<String[]> quads = firstPredicate();
		String[] first = quads.get(0);
		try (VortexRdfStore store = VortexRdfStoreTest.open("dictionary", inMemory)) {
			long object = store.dictionary().get().encode(first[2]);
			Probe kept = Probe.of(null, first[1], null, null).keep(Position.OBJECT, object);
			assertTrue(store.count(kept) >= 1, "the keep holds the first quad");
			ViewStatistics v = store.viewStatistics(kept);
			assertEquals(new CountHint(null, quads.size()), v.rows(), "the predicate's quads bound the rows kept");
			assertArrayEquals(new CountHint[] { new CountHint(null, distinct(quads, 0)), null,
					new CountHint(null, distinct(quads, 2)), null }, v.distinctCounts());
			assertEquals(exact(1), store.viewStatistics(kept.limit(1)).rows(), "a window runs the keep to its end");
		}
	}

	@Test
	void aPatternBindingNoPredicateHasNoDistinctCounts() {
		String s = VortexRdfStoreTest.quads.get(0)[0];
		try (VortexRdfStore store = VortexRdfStoreTest.open("copy", false)) {
			ViewStatistics all = store.viewStatistics(null, null, null, null);
			assertEquals(exact(VortexRdfStoreTest.quads.size()), all.rows());
			assertArrayEquals(NONE, all.distinctCounts());
			assertArrayEquals(NONE, store.viewStatistics(s, null, null, null).distinctCounts());
		}
	}

	@ParameterizedTest
	@ValueSource(strings = { "default", "typed" })
	void aStoreWithoutCodesHasNoDistinctCounts(String name) {
		List<String[]> quads = firstPredicate();
		try (VortexRdfStore store = VortexRdfStoreTest.open(name, false)) {
			ViewStatistics v = store.viewStatistics(null, quads.get(0)[1], null, null);
			assertTrue(v.rows().upperBound() >= quads.size(), v.toString());
			assertArrayEquals(NONE, v.distinctCounts());
		}
	}

	@ParameterizedTest
	@ValueSource(booleans = { false, true })
	void aFileWrittenBeforePredicateCountsHasNoDistinctCounts(boolean inMemory) {
		try (VortexRdfStore store = VortexRdfStoreTest.open("before-counts", inMemory)) {
			assertEquals("dictionary", store.layout());
			String p = store.quads(Probe.of(null, null, null, null)).get(0)[1];
			ViewStatistics v = store.viewStatistics(null, p, null, null);
			assertTrue(v.rows().upperBound() > 0, v.toString());
			assertArrayEquals(NONE, v.distinctCounts());
		}
	}

	@Test
	void theDistinctCountsAreTheCallersCopy() {
		String p = VortexRdfStoreTest.quads.get(0)[1];
		try (VortexRdfStore store = VortexRdfStoreTest.open("copy", false)) {
			ViewStatistics v = store.viewStatistics(null, p, null, null);
			CountHint subjects = v.distinctCounts()[0];
			v.distinctCounts()[0] = null;
			assertEquals(subjects, v.distinctCounts()[0]);
		}
	}

	@Test
	void statisticsPrintAndCompareByValue() {
		ViewStatistics v = new ViewStatistics(new CountHint(null, 9), new CountHint[] { exact(3), null, null, null });
		assertEquals("ViewStatistics[rows=CountHint[exact=null, upperBound=9], distinctCounts=["
				+ "CountHint[exact=3, upperBound=3], null, null, null]]", v.toString());
		assertEquals(v, new ViewStatistics(new CountHint(null, 9), new CountHint[] { exact(3), null, null, null }));
		assertNotEquals(v, new ViewStatistics(new CountHint(null, 9), NONE));
	}

	@Test
	void aHintPastItsBoundIsRefused() {
		IllegalArgumentException past = assertThrows(IllegalArgumentException.class, () -> new CountHint(4L, 3));
		assertEquals("exact count 4 is past its upper bound 3", past.getMessage());
		IllegalArgumentException negative = assertThrows(IllegalArgumentException.class,
				() -> new CountHint(null, -1));
		assertEquals("a count is never negative: exact null, upper bound -1", negative.getMessage());
		assertThrows(IllegalArgumentException.class, () -> new CountHint(-1L, 3));
	}

	@Test
	void aCancelledTokenStopsTheCall() {
		CancelToken token = new CancelToken();
		token.cancel();
		try (VortexRdfStore store = VortexRdfStoreTest.open("copy", false)) {
			assertThrows(CancellationException.class,
					() -> store.viewStatistics(Probe.of(null, null, null, null), token));
		}
	}
}
