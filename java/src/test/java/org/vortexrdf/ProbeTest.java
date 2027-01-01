package org.vortexrdf;

import static org.junit.jupiter.api.Assertions.assertArrayEquals;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertNotEquals;
import static org.junit.jupiter.api.Assertions.assertNull;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

import java.io.IOException;
import java.io.UncheckedIOException;
import java.nio.ByteBuffer;
import java.nio.ByteOrder;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.List;
import java.util.function.Predicate;
import java.util.stream.Collectors;

import org.junit.jupiter.api.BeforeAll;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.ValueSource;
import org.vortexrdf.Probe.Position;
import org.vortexrdf.TermDictionary.CodeRange;

/**
 * Probes through the native library: patterns whose positions are free, terms or codes, narrowed by keeps and a
 * window, read by every read of the store, against the oracle the fixture stores were built from.
 */
class ProbeTest {
	/** Room for every row of the fixtures' matches. */
	private static final int ROWS = 4096;

	@BeforeAll
	static void loadOracle() throws IOException {
		VortexRdfStoreTest.loadOracle();
	}

	private static ByteBuffer rowBuffer() {
		return ByteBuffer.allocateDirect(ROWS * VortexRdfStore.ROW_BYTES).order(ByteOrder.nativeOrder());
	}

	/** Rows tab-joined, in their order. */
	private static List<String> joined(List<String[]> rows) {
		return rows.stream().map(VortexRdfStoreTest::key).collect(Collectors.toList());
	}

	/** Rows tab-joined, sorted. */
	private static List<String> sorted(List<String[]> rows) {
		return joined(rows).stream().sorted().collect(Collectors.toList());
	}

	/** The oracle's rows a pattern matches that also pass {@code keep}, tab-joined, sorted. */
	private static List<String> want(String[] pattern, Predicate<String[]> keep) {
		return VortexRdfStoreTest.quads.stream().filter(q -> {
			for (int i = 0; i < 4; i++) {
				if (pattern[i] != null && !pattern[i].equals(q[i])) {
					return false;
				}
			}
			return keep.test(q);
		}).map(VortexRdfStoreTest::key).sorted().collect(Collectors.toList());
	}

	/** Every row of a read of codes, each written {@code rows} at a time, its codes spelled. */
	private static List<String[]> spelled(CodeChunks chunks, TermDictionary dict, int rows) {
		ByteBuffer out = rowBuffer();
		List<String[]> spelled = new ArrayList<>();
		try (chunks) {
			for (int n; (n = chunks.next(out, rows)) > 0;) {
				spelled.addAll(spelled(out, n, dict));
			}
		}
		return spelled;
	}

	/** The first {@code n} rows of codes in {@code out}, spelled. */
	private static List<String[]> spelled(ByteBuffer out, int n, TermDictionary dict) {
		List<String[]> rows = new ArrayList<>();
		for (int row = 0; row < n; row++) {
			String[] quad = new String[4];
			for (int i = 0; i < 4; i++) {
				quad[i] = dict.decode(out.getLong(row * VortexRdfStore.ROW_BYTES + 8 * i));
			}
			rows.add(quad);
		}
		return rows;
	}

	/** The probe of {@code pattern} with the bound positions in {@code mask} bound by code, the others by term. */
	private static Probe mixed(String[] pattern, int mask, TermDictionary dict) {
		Probe probe = Probe.of(null, null, null, null);
		for (Position position : Position.values()) {
			String term = pattern[position.ordinal()];
			if (term != null) {
				probe = (mask & 1 << position.ordinal()) != 0 ? probe.with(position, dict.encode(term))
						: probe.with(position, term);
			}
		}
		return probe;
	}

	@ParameterizedTest
	@ValueSource(strings = { "dictionary", "copy", "reference" })
	void codesAndTermsMixInEveryRead(String name) {
		for (boolean inMemory : new boolean[] { false, true }) {
			try (VortexRdfStore store = VortexRdfStoreTest.open(name, inMemory)) {
				TermDictionary dict = store.dictionary().get();
				ByteBuffer out = rowBuffer();
				for (String[] p : VortexRdfStoreTest.patterns()) {
					List<String> want = want(p, q -> true);
					List<Probe> probes = new ArrayList<>();
					for (int mask = 0; mask < 16; mask++) {
						Probe probe = mixed(p, mask, dict);
						probes.add(probe);
						String tag = name + " inMemory=" + inMemory + " " + Arrays.toString(p) + " codes " + mask;
						assertEquals(want.size(), store.count(probe), tag + " count");
						List<String[]> quads = store.quads(probe);
						assertEquals(want, sorted(quads), tag + " quads");
						List<String[]> iterated = new ArrayList<>();
						try (QuadIterator rows = store.iterateQuads(probe, 7)) {
							rows.forEachRemaining(iterated::add);
						}
						assertEquals(joined(quads), joined(iterated), tag + " iterateQuads, in quads' order");
						assertEquals(want, sorted(spelled(store.matchCodeChunks(probe, 7), dict, 5)), tag + " chunks");
						int n = store.matchCodes(probe, out, ROWS);
						assertEquals(want, sorted(spelled(out, n, dict)), tag + " matchCodes");
					}
					long[] counts = store.countMany(probes);
					assertEquals(16, counts.length);
					for (long count : counts) {
						assertEquals(want.size(), count, name + " " + Arrays.toString(p) + " countMany");
					}
					// A batch binding codes alone, whose probes cross without terms.
					Probe codes = mixed(p, 15, dict);
					assertArrayEquals(new long[] { want.size(), want.size() }, store.countMany(List.of(codes, codes)),
							name + " " + Arrays.toString(p) + " countMany of codes");
				}
			}
		}
	}

	/** Probes of different counts, so an answer out of place shows. */
	@ParameterizedTest
	@ValueSource(strings = { "dictionary", "copy", "reference", "default", "typed" })
	void countManyAnswersInOrderWhateverItsLookahead(String name) {
		List<Probe> probes = new ArrayList<>();
		for (String[] p : VortexRdfStoreTest.patterns()) {
			probes.add(Probe.of(p[0], p[1], p[2], p[3]));
		}
		long[] counts = VortexRdfStoreTest.patterns().stream().mapToLong(p -> want(p, q -> true).size()).toArray();
		assertTrue(Arrays.stream(counts).distinct().count() > 3, "counts too alike: " + Arrays.toString(counts));
		for (boolean inMemory : new boolean[] { false, true }) {
			try (VortexRdfStore store = VortexRdfStoreTest.open(name, inMemory)) {
				assertArrayEquals(counts, store.countMany(probes), name + " inMemory=" + inMemory);
				for (int lookahead : new int[] { 1, 3, 64 }) {
					assertArrayEquals(counts, store.countMany(probes, lookahead),
							name + " inMemory=" + inMemory + ", looking " + lookahead + " ahead");
				}
			}
		}
	}

	@Test
	void aTermTheStoreLacksIsAbsentNotFree() {
		try (VortexRdfStore store = VortexRdfStoreTest.open("dictionary", false)) {
			TermDictionary dict = store.dictionary().get();
			long absent = dict.encode("<http://example.org/absent>");
			assertEquals(VortexRdfStore.ABSENT, absent);
			assertNull(dict.decode(VortexRdfStore.ABSENT));
			assertArrayEquals(new String[] { null }, dict.decodeMany(new long[] { VortexRdfStore.ABSENT }));
			for (Position position : Position.values()) {
				Probe probe = Probe.of(null, null, null, null).with(position, absent);
				assertEquals(0, store.count(probe), position.toString());
				assertTrue(store.quads(probe).isEmpty(), position.toString());
			}
			long[] codes = { VortexRdfStore.NONE, VortexRdfStore.NONE, VortexRdfStore.NONE, VortexRdfStore.NONE };
			for (int i = 0; i < 4; i++) {
				long[] pattern = codes.clone();
				pattern[i] = absent;
				assertEquals(0, store.countCodes(pattern[0], pattern[1], pattern[2], pattern[3]), "countCodes " + i);
			}
			// A literal's code as a subject, and a code past the dictionary: no rows, no error.
			String literal = VortexRdfStoreTest.quads.stream().filter(q -> q[2].startsWith("\"")).findFirst().get()[2];
			assertEquals(0, store.count(Probe.ofCodes(dict.encode(literal), -1, -1, -1)));
			assertEquals(0, store.count(Probe.ofCodes(-1, -1, dict.size() + 5, -1)));
		}
	}

	/**
	 * No store holds half a surrogate pair, which UTF-8 cannot spell, so a probe that binds one matches nothing in any
	 * read, as {@link TermDictionary#encode} finds no code for it: what is put in its place would match another term.
	 */
	@ParameterizedTest
	@ValueSource(strings = { "dictionary", "copy", "reference", "default", "typed" })
	void aTermWithAnUnpairedSurrogateMatchesNothing(String name) {
		String lost = "\uFFFD\uFFFD\uFFFD";
		String stored = VortexRdfStoreTest.quads.stream().map(q -> q[2]).filter(o -> o.contains(lost)).findFirst().get();
		Probe whole = Probe.of(null, null, stored, null);
		for (boolean inMemory : new boolean[] { false, true }) {
			try (VortexRdfStore store = VortexRdfStoreTest.open(name, inMemory)) {
				long rows = store.count(whole);
				assertTrue(rows > 0, "the store holds the term the binding would put in its place");
				for (String half : new String[] { "\uD83D", "\uDE00" }) {
					String literal = stored.replace(lost, half);
					String iri = "<http://example.org/" + half + ">";
					for (Probe probe : List.of(Probe.of(null, null, literal, null), Probe.of(iri, null, null, null),
							Probe.of(iri, null, literal, null), Probe.of(null, null, literal, null).offset(1).limit(5),
							Probe.of(null, null, null, null).with(Position.OBJECT, literal))) {
						String tag = name + " inMemory=" + inMemory + " " + probe;
						assertEquals(0, store.count(probe), tag + " count");
						assertArrayEquals(new long[] { rows, 0, rows }, store.countMany(List.of(whole, probe, whole)),
								tag + " countMany");
						assertEquals(0L, store.viewStatistics(probe).rows().exact(), tag + " viewStatistics");
						assertTrue(store.quads(probe).isEmpty(), tag + " quads");
						try (QuadIterator quads = store.iterateQuads(probe)) {
							assertFalse(quads.hasNext(), tag + " iterateQuads");
						}
						if (store.dictionary().isPresent()) {
							assertEquals(0, store.matchCodes(probe, rowBuffer(), ROWS), tag + " matchCodes");
							try (CodeChunks chunks = store.matchCodeChunks(probe)) {
								assertEquals(0, chunks.next(rowBuffer(), ROWS), tag + " matchCodeChunks");
							}
						}
						// It is still the probe it was built as, and a malformed term beside it is still refused.
						assertTrue(probe.toString().contains(half), tag);
						assertThrows(IllegalArgumentException.class,
								() -> store.count(probe.with(Position.PREDICATE, "not a term")), tag);
					}
				}
			}
		}
	}

	@ParameterizedTest
	@ValueSource(strings = { "dictionary", "copy", "reference" })
	void keepsNarrowEveryRead(String name) {
		for (boolean inMemory : new boolean[] { false, true }) {
			try (VortexRdfStore store = VortexRdfStoreTest.open(name, inMemory)) {
				TermDictionary dict = store.dictionary().get();
				String[] first = VortexRdfStoreTest.quads.get(0);
				String[] last = VortexRdfStoreTest.quads.get(VortexRdfStoreTest.quads.size() - 1);
				String[] byPredicate = { null, first[1], null, null };
				TermDictionary.CodeRange iris = dict.ranges().iris();
				// A set in any order, with a repeat and a code no quad holds; a range; both, on one pattern.
				long[] subjects = { dict.encode(last[0]), dict.encode(first[0]), dict.encode(first[0]), dict.size() + 9 };
				List<Object[]> cases = List.of(
						new Object[] { Probe.of(null, null, null, null).keep(Position.SUBJECT, subjects),
								new String[4], (Predicate<String[]>) q -> q[0].equals(first[0]) || q[0].equals(last[0]) },
						new Object[] { Probe.of(null, first[1], null, null).keepRange(Position.OBJECT, iris.start(), iris.end()),
								byPredicate, (Predicate<String[]>) q -> iris.contains(dict.encode(q[2])) },
						new Object[] {
								Probe.of(null, null, null, null).keep(Position.SUBJECT, subjects)
										.keepRange(Position.OBJECT, iris.start(), iris.end()),
								new String[4],
								(Predicate<String[]>) q -> (q[0].equals(first[0]) || q[0].equals(last[0]))
										&& iris.contains(dict.encode(q[2])) },
						new Object[] { Probe.of(null, null, null, null).keep(Position.GRAPH), new String[4],
								(Predicate<String[]>) q -> false });
				ByteBuffer out = rowBuffer();
				for (Object[] c : cases) {
					Probe probe = (Probe) c[0];
					@SuppressWarnings("unchecked")
					List<String> want = want((String[]) c[1], (Predicate<String[]>) c[2]);
					String tag = name + " inMemory=" + inMemory + " " + cases.indexOf(c);
					assertEquals(want.size(), store.count(probe), tag + " count");
					assertEquals(want, sorted(store.quads(probe)), tag + " quads");
					assertEquals(want, sorted(spelled(store.matchCodeChunks(probe), dict, 3)), tag + " chunks");
					assertEquals(want, sorted(spelled(out, store.matchCodes(probe, out, ROWS), dict)), tag + " matchCodes");
					assertArrayEquals(new long[] { want.size() }, store.countMany(List.of(probe)), tag + " countMany");
				}
			}
		}
	}

	@ParameterizedTest
	@ValueSource(strings = { "dictionary", "copy", "reference", "default", "typed" })
	void windowsCutEveryReadOnEveryLayout(String name) {
		long[][] windows = { { 0, 2 }, { 1, 3 }, { 3, 100 }, { 6, 1 }, { 0, 0 }, { 2, -1 }, { 1000, 5 } };
		for (boolean inMemory : new boolean[] { false, true }) {
			try (VortexRdfStore store = VortexRdfStoreTest.open(name, inMemory)) {
				TermDictionary dict = store.dictionary().orElse(null);
				ByteBuffer out = rowBuffer();
				for (String[] p : VortexRdfStoreTest.patterns()) {
					Probe probe = Probe.of(p[0], p[1], p[2], p[3]);
					List<String> all = joined(store.quads(probe));
					for (long[] w : windows) {
						Probe windowed = probe.offset(w[0]);
						int from = (int) Math.min(w[0], all.size());
						int to = all.size();
						if (w[1] >= 0) {
							windowed = windowed.limit(w[1]);
							to = (int) Math.min(w[0] + w[1], all.size());
						}
						List<String> want = all.subList(from, to);
						String tag = name + " inMemory=" + inMemory + " " + Arrays.toString(p) + " " + Arrays.toString(w);
						assertEquals(want.size(), store.count(windowed), tag + " count");
						assertEquals(want, joined(store.quads(windowed)), tag + " quads");
						List<String[]> iterated = new ArrayList<>();
						try (QuadIterator rows = store.iterateQuads(windowed, 2)) {
							rows.forEachRemaining(iterated::add);
						}
						assertEquals(want, joined(iterated), tag + " iterateQuads");
						if (dict != null) {
							// The code reads take quads' rows, in its order; the fewer of the window's and the
							// caller's rows.
							assertEquals(want, joined(spelled(store.matchCodeChunks(windowed, 2), dict, 3)),
									tag + " matchCodeChunks");
							assertEquals(want, joined(spelled(out, store.matchCodes(windowed, out, ROWS), dict)),
									tag + " matchCodes");
							assertEquals(want.subList(0, Math.min(1, want.size())),
									joined(spelled(out, store.matchCodes(windowed, out, 1), dict)), tag + " one row");
						}
					}
					// A limit of one is an existence test.
					assertEquals(all.isEmpty() ? 0 : 1, store.count(probe.limit(1)), name + " " + Arrays.toString(p));
				}
			}
		}
	}

	@Test
	void aProbeIsAValueEachMethodCopies() {
		Probe base = Probe.of("<http://example.org/s>", null, null, null);
		Probe bound = base.with(Position.OBJECT, 3).keep(Position.GRAPH, 1, 2).offset(4).limit(5);
		assertEquals(Probe.of("<http://example.org/s>", null, null, null), base);
		assertTrue(bound.toString().contains("3") && bound.toString().contains("limit"), bound.toString());
		// Probes built alike are equal, and hash alike; a keep's codes are kept in their order.
		Probe again = base.with(Position.OBJECT, 3).keep(Position.GRAPH, 1, 2).offset(4).limit(5);
		assertEquals(bound, again);
		assertEquals(bound.hashCode(), again.hashCode());
		assertNotEquals(bound, bound.limit(6));
		assertNotEquals(bound, base.with(Position.OBJECT, 3).keep(Position.GRAPH, 2, 1).offset(4).limit(5));
		assertNotEquals(bound, base.with(Position.OBJECT, 3).keepRange(Position.GRAPH, 1, 2).offset(4).limit(5));
		assertNotEquals(base, Probe.of(null, null, "<http://example.org/s>", null));
		// Freeing a position: a null term, a negative code. A code replaces a term.
		Probe free = Probe.of(null, null, null, null);
		assertEquals(free, base.with(Position.SUBJECT, (String) null));
		assertEquals(free, base.with(Position.SUBJECT, VortexRdfStore.NONE));
		assertEquals(free, Probe.ofCodes(-1, -1, -1, -5));
		assertEquals(Probe.ofCodes(7, -1, -1, -1), base.with(Position.SUBJECT, 7));
		long[] codes = { 7, 8 };
		Probe kept = base.keep(Position.SUBJECT, codes);
		codes[0] = 9;
		assertEquals(base.keep(Position.SUBJECT, 7, 8), kept, "the keep copies its codes");
	}

	@Test
	void aKeepOfRangesIsAValueOfItsRanges() {
		Probe all = Probe.of(null, null, null, null);
		Probe kept = all.keepRanges(Position.OBJECT, List.of(CodeRange.of(8, 10), CodeRange.of(13, 16)));
		assertEquals("Probe[keep o {[8, 10), [13, 16)}]", kept.toString());
		assertEquals("Probe[keep o {}]", all.keepRanges(Position.OBJECT, List.of()).toString());
		Probe again = all.keepRanges(Position.OBJECT, List.of(CodeRange.of(8, 10), CodeRange.of(13, 16)));
		assertEquals(kept, again);
		assertEquals(kept.hashCode(), again.hashCode());
		assertNotEquals(kept, all.keepRanges(Position.OBJECT, List.of(CodeRange.of(8, 10))));
		assertNotEquals(all.keepRange(Position.OBJECT, 8, 10),
				all.keepRanges(Position.OBJECT, List.of(CodeRange.of(8, 10))));
		assertThrows(NullPointerException.class, () -> all.keepRanges(Position.OBJECT, null));
		assertThrows(NullPointerException.class,
				() -> all.keepRanges(Position.OBJECT, Arrays.asList(CodeRange.of(8, 10), null)));
		assertThrows(NullPointerException.class, () -> all.keepRanges(null, List.of()));
	}

	@Test
	void aCodeRangeIsAValueOfItsEnds() {
		CodeRange range = CodeRange.of(8, 10);
		assertEquals("[8, 10)", range.toString());
		assertEquals(CodeRange.of(8, 10), range);
		assertEquals(CodeRange.of(8, 10).hashCode(), range.hashCode());
		assertNotEquals(CodeRange.of(8, 11), range);
		assertNotEquals(CodeRange.of(7, 10), range);
		assertThrows(IllegalArgumentException.class, () -> CodeRange.of(-1, 2));
		assertThrows(IllegalArgumentException.class, () -> CodeRange.of(1, -2));
	}

	@Test
	void malformedProbesAreRefusedBeforeAnyRead() {
		Probe all = Probe.of(null, null, null, null);
		assertThrows(IllegalArgumentException.class, () -> all.offset(-1));
		assertThrows(IllegalArgumentException.class, () -> all.limit(-1));
		assertThrows(IllegalArgumentException.class, () -> all.keep(Position.SUBJECT, 1, -1));
		assertThrows(IllegalArgumentException.class, () -> all.keepRange(Position.SUBJECT, -1, 3));
		assertThrows(NullPointerException.class, () -> all.keep(null, 1));
		assertThrows(NullPointerException.class, () -> all.with(null, 1));
		try (VortexRdfStore store = VortexRdfStoreTest.open("dictionary", false)) {
			assertThrows(NullPointerException.class, () -> store.count((Probe) null));
			assertThrows(NullPointerException.class, () -> store.countMany(Arrays.asList(all, null)));
			assertArrayEquals(new long[0], store.countMany(List.of()));
			assertArrayEquals(new long[0], store.countMany(List.of(), 1));
			assertThrows(IllegalArgumentException.class, () -> store.countMany(List.of(all), 0));
			assertThrows(IllegalArgumentException.class, () -> store.countMany(List.of(all), -1));
			IllegalArgumentException malformed = assertThrows(IllegalArgumentException.class,
					() -> store.countMany(List.of(all, Probe.of(null, "not a term", null, null))));
			assertTrue(malformed.getMessage().contains("pattern predicate"), malformed.getMessage());
			assertThrows(IllegalArgumentException.class, () -> store.iterateQuads(all, 0));
			assertThrows(IllegalArgumentException.class, () -> store.matchCodeChunks(all, 0));
		}
	}

	@Test
	void failuresAreTypedByTheirCause() {
		try (VortexRdfStore store = VortexRdfStoreTest.open("dictionary", false);
				VortexRdfStore flat = VortexRdfStoreTest.open("default", false)) {
			// A malformed term is the caller's argument.
			IllegalArgumentException subject = assertThrows(IllegalArgumentException.class,
					() -> store.count("\"a literal\"", null, null, null));
			assertTrue(subject.getMessage().contains("pattern subject"), subject.getMessage());
			assertThrows(IllegalArgumentException.class, () -> store.quads(Probe.of(null, null, "<bad iri", null)));
			// A code or a keep on a store of strings is what the store cannot do.
			VortexException code = assertThrows(VortexException.class,
					() -> flat.count(Probe.ofCodes(0, -1, -1, -1)));
			assertTrue(code.getMessage().contains("no term dictionary"), code.getMessage());
			VortexException keep = assertThrows(VortexException.class,
					() -> flat.quads(Probe.of(null, null, null, null).keep(Position.SUBJECT, 0)));
			assertTrue(keep.getMessage().contains("Dictionary layout"), keep.getMessage());
			assertThrows(VortexException.class, () -> flat.matchCodes(Probe.of(null, null, null, null), rowBuffer(), 2));
			// Every position free reads every layout: a count reads no code.
			assertEquals(VortexRdfStoreTest.quads.size(),
					flat.countCodes(VortexRdfStore.NONE, VortexRdfStore.NONE, VortexRdfStore.NONE, VortexRdfStore.NONE));
		}
		UncheckedIOException missing = assertThrows(UncheckedIOException.class,
				() -> VortexRdfStore.open(java.nio.file.Paths.get(System.getProperty("vortexrdf.fixtures"), "missing.vortex")));
		assertTrue(missing.getCause() instanceof IOException);
		assertEquals(0, Native.openHandles());
	}
}
