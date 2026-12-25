package org.vortexrdf;

import static org.junit.jupiter.api.Assertions.assertArrayEquals;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

import java.io.IOException;
import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.nio.file.Paths;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.List;
import java.util.Locale;
import java.util.Map;
import java.util.Set;
import java.util.TreeMap;
import java.util.TreeSet;
import java.util.stream.IntStream;
import java.util.stream.LongStream;

import org.junit.jupiter.api.BeforeAll;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.ValueSource;
import org.vortexrdf.TermPredicate.CaseMap;

/**
 * Term predicates over dictionary codes through the native library: every filter case of the engine's tests
 * (tests/common/mod.rs) against what the dictionary answered when the fixtures were built (filters.tsv), conjunctions
 * against their members' answers combined, and what crosses the JNI boundary: candidates, errors. Python's binding
 * tests read the same stores and predicates.
 */
class FilterCodesTest {
	private static final String XSD = "http://www.w3.org/2001/XMLSchema#";

	/**
	 * The members the conjunctions combine, Python's (numeric bounds, a tag, a datatype, a kind, string kinds) and a
	 * regular expression whose flag decides what it matches, so that a member after the first must bring its own.
	 */
	private static final List<TermPredicate> MEMBERS = List.of(TermPredicate.of("num_gt", "5"),
			TermPredicate.of("num_lt", "10"), TermPredicate.of("num_ne", "7"),
			TermPredicate.of("num_le", "\"12\"^^<" + XSD + "integer>"), TermPredicate.of("num_ge", "1e1"),
			TermPredicate.of("lang", "en"), TermPredicate.of("datatype", XSD + "integer"), TermPredicate.of("is_iri", ""),
			TermPredicate.of("str_prefix", "http://ex.org/o").asStr(true),
			TermPredicate.of("contains", "\"b\"").caseMap(CaseMap.LOWER), TermPredicate.of("regex", "^ABC").flags("i"));

	/** A line of filters.tsv: a store's answer for a predicate, its codes or its refusal's message. */
	private record Answer(String store, TermPredicate predicate, long[] passed, long[] undecided, String error) {
	}

	private static List<Answer> answers;

	@BeforeAll
	static void loadAnswers() throws IOException {
		VortexRdfStoreTest.loadOracle();
		answers = new ArrayList<>();
		String fixtures = System.getProperty("vortexrdf.fixtures");
		for (String line : Files.readAllLines(Paths.get(fixtures, "filters.tsv"), StandardCharsets.UTF_8)) {
			String[] f = line.split("\t", -1);
			CaseMap caseMap = f[4].isEmpty() ? null : CaseMap.valueOf(f[4].toUpperCase(Locale.ROOT));
			TermPredicate predicate = TermPredicate.of(f[1], f[2]).flags(f[3]).caseMap(caseMap)
					.asStr(Boolean.parseBoolean(f[5]));
			if (f[6].equals("ok")) {
				assertEquals(9, f.length, line);
				answers.add(new Answer(f[0], predicate, codes(f[7]), codes(f[8]), null));
			} else {
				assertEquals("error", f[6], line);
				assertEquals(8, f.length, line);
				answers.add(new Answer(f[0], predicate, null, null, f[7]));
			}
		}
	}

	private static long[] codes(String field) {
		return field.isEmpty() ? new long[0] : Arrays.stream(field.split(" ")).mapToLong(Long::parseLong).toArray();
	}

	private static long[] every(TermDictionary dict) {
		return LongStream.range(0, dict.size()).toArray();
	}

	/**
	 * Both calls of one predicate, {@code filterCodes} and {@code filterCodesAll} of it alone, answer as the dictionary
	 * did when the fixtures were built, file and memory alike: the same codes, or the same refusal.
	 */
	@ParameterizedTest
	@ValueSource(booleans = { false, true })
	void everyCaseAnswersAsTheDictionaryDoes(boolean inMemory) {
		Map<String, Integer> replayed = new TreeMap<>();
		for (String name : List.of("numbers", "people", "texts")) {
			try (VortexRdfStore store = VortexRdfStoreTest.open(name, inMemory)) {
				TermDictionary dict = store.dictionary().get();
				long[] every = every(dict);
				for (Answer answer : answers) {
					if (!answer.store().equals(name)) {
						continue;
					}
					TermPredicate predicate = answer.predicate();
					String tag = name + " " + predicate;
					if (answer.error() == null) {
						for (TermDictionary.Filtered got : List.of(dict.filterCodes(predicate, every),
								dict.filterCodesAll(List.of(predicate), every))) {
							assertArrayEquals(answer.passed(), got.passed(), tag);
							assertArrayEquals(answer.undecided(), got.undecided(), tag);
						}
					} else {
						IllegalArgumentException one = assertThrows(IllegalArgumentException.class,
								() -> dict.filterCodes(predicate, every), tag);
						IllegalArgumentException all = assertThrows(IllegalArgumentException.class,
								() -> dict.filterCodesAll(List.of(predicate), every), tag);
						assertEquals(answer.error(), one.getMessage(), tag);
						assertEquals(answer.error(), all.getMessage(), tag);
					}
					replayed.merge(name, 1, Integer::sum);
				}
			}
		}
		assertEquals(Set.of("numbers", "people", "texts"), replayed.keySet());
		assertTrue(replayed.values().stream().allMatch(n -> n > 100), replayed.toString());
	}

	/**
	 * A conjunction passes a candidate every member passes, fails one a member fails, and leaves the rest undecided:
	 * each member alone, every ordered pair and every set of three of Python's members, over every code and every
	 * other code.
	 */
	@ParameterizedTest
	@ValueSource(booleans = { false, true })
	void aConjunctionAnswersAsItsMembersCombined(boolean inMemory) {
		try (VortexRdfStore store = VortexRdfStoreTest.open("numbers", inMemory)) {
			TermDictionary dict = store.dictionary().get();
			long[] every = every(dict);
			long[] everyOther = IntStream.range(0, every.length).filter(i -> i % 2 == 1).mapToLong(i -> every[i])
					.toArray();
			for (long[] codes : List.of(every, everyOther)) {
				List<TermDictionary.Filtered> alone = new ArrayList<>();
				for (TermPredicate member : MEMBERS) {
					alone.add(dict.filterCodes(member, codes));
				}
				for (int[] group : groups(MEMBERS.size())) {
					List<TermPredicate> members = new ArrayList<>();
					List<TermDictionary.Filtered> answers = new ArrayList<>();
					for (int i : group) {
						members.add(MEMBERS.get(i));
						answers.add(alone.get(i));
					}
					TermDictionary.Filtered got = dict.filterCodesAll(members, codes);
					long[][] want = conjunction(answers, codes);
					assertArrayEquals(want[0], got.passed(), members.toString());
					assertArrayEquals(want[1], got.undecided(), members.toString());
				}
			}
		}
	}

	/** Python's groups of {@code n} members, by index: each alone, every ordered pair, every set of three. */
	private static List<int[]> groups(int n) {
		List<int[]> groups = new ArrayList<>();
		for (int i = 0; i < n; i++) {
			groups.add(new int[] { i });
			for (int j = 0; j < n; j++) {
				if (j != i) {
					groups.add(new int[] { i, j });
				}
			}
		}
		for (int i = 0; i < n; i++) {
			for (int j = i + 1; j < n; j++) {
				for (int k = j + 1; k < n; k++) {
					groups.add(new int[] { i, j, k });
				}
			}
		}
		return groups;
	}

	/** {@code {passed, undecided}} of the three-valued conjunction of the members' answers over {@code codes}. */
	private static long[][] conjunction(List<TermDictionary.Filtered> answers, long[] codes) {
		LongStream.Builder passed = LongStream.builder();
		LongStream.Builder undecided = LongStream.builder();
		for (long code : codes) {
			boolean failed = false;
			boolean open = false;
			for (TermDictionary.Filtered answer : answers) {
				boolean passes = Arrays.binarySearch(answer.passed(), code) >= 0;
				boolean opens = Arrays.binarySearch(answer.undecided(), code) >= 0;
				failed |= !passes && !opens;
				open |= opens;
			}
			if (!failed) {
				(open ? undecided : passed).add(code);
			}
		}
		return new long[][] { passed.build().toArray(), undecided.build().toArray() };
	}

	/**
	 * {@code ?x > 5 && ?x < 10} in one call: the numbers between, by value; the default graph's name, no term, and an
	 * integer past 64 bits are undecided; every other term fails.
	 */
	@Test
	void aRangeIsOneCall() {
		try (VortexRdfStore store = VortexRdfStoreTest.open("numbers", false)) {
			TermDictionary dict = store.dictionary().get();
			TermDictionary.Filtered range = dict.filterCodesAll(
					List.of(TermPredicate.of("num_gt", "5"), TermPredicate.of("num_lt", "10")), every(dict));
			Set<String> want = new TreeSet<>(List.of("\"7.5\"^^<" + XSD + "decimal>"));
			for (int i = 6; i < 10; i++) {
				want.add("\"" + i + "\"^^<" + XSD + "integer>");
			}
			assertEquals(want, new TreeSet<>(Arrays.asList(dict.decodeMany(range.passed()))));
			assertArrayEquals(new String[] { "", "\"99999999999999999999\"^^<" + XSD + "integer>" },
					dict.decodeMany(range.undecided()));
		}
	}

	/**
	 * A predicate's argument crosses whole: two-byte characters, characters past the Basic Multilingual Plane and a
	 * NUL, the last two of which JNI's modified UTF-8 spells unlike UTF-8. (Under a case map or flag {@code i}, a
	 * non-ASCII argument leaves every text undecided, as the replayed answers show.)
	 */
	@ParameterizedTest
	@ValueSource(booleans = { false, true })
	void anArgumentPastAsciiCrossesWhole(boolean inMemory) {
		try (VortexRdfStore store = VortexRdfStoreTest.open("texts", inMemory)) {
			TermDictionary dict = store.dictionary().get();
			long[] every = every(dict);
			for (Map.Entry<TermPredicate, String> match : List.of(
					Map.entry(TermPredicate.of("contains", "\"é\""), "\"café\""),
					Map.entry(TermPredicate.of("str_prefix", "http://ex.org/zoë").asStr(true), "<http://ex.org/zoë>"),
					Map.entry(TermPredicate.of("strstarts", "\"\uD83D\uDE00\""), "\"\uD83D\uDE00 grin\""),
					Map.entry(TermPredicate.of("regex", "^\uD83D\uDE00 g"), "\"\uD83D\uDE00 grin\""),
					Map.entry(TermPredicate.of("contains", "\"a\u0000b\""), "\"a\\u0000b\""),
					Map.entry(TermPredicate.of("regex", "a\u0000b"), "\"a\\u0000b\""))) {
				TermPredicate predicate = match.getKey();
				assertArrayEquals(new String[] { match.getValue() },
						dict.decodeMany(dict.filterCodes(predicate, every).passed()), predicate.toString());
			}
		}
	}

	/** A regular expression reads its flags: {@code i} matches regardless of case. */
	@Test
	void aRegexReadsItsFlags() {
		try (VortexRdfStore store = VortexRdfStoreTest.open("people", true)) {
			TermDictionary dict = store.dictionary().get();
			TermPredicate alice = TermPredicate.of("regex", "^ALICE$");
			assertEquals(0, dict.filterCodes(alice, every(dict)).passed().length);
			long[] passed = dict.filterCodes(alice.flags("i"), every(dict)).passed();
			assertArrayEquals(new String[] { "\"Alice\"" }, dict.decodeMany(passed));
		}
	}

	/**
	 * Both calls check their candidates alike, with the same message: sorted, unique, inside the dictionary, none
	 * negative, a code past 32 bits refused whole rather than read as its low bits. A conjunction needs a member;
	 * nothing may be null; no candidates are two empty arrays.
	 */
	@ParameterizedTest
	@ValueSource(booleans = { false, true })
	void argumentErrors(boolean inMemory) {
		VortexRdfStore store = VortexRdfStoreTest.open("numbers", inMemory);
		TermDictionary dict = store.dictionary().get();
		long n = dict.size();
		long[] every = every(dict);
		TermPredicate gt = TermPredicate.of("num_gt", "5");
		TermPredicate lt = TermPredicate.of("num_lt", "10");
		String outside = " is outside the dictionary (" + n + " terms)";
		// The low 32 bits of 2^32 and 2^32 + 1 are codes 0 and 1, both inside it.
		for (Map.Entry<long[], String> refusal : List.of(
				Map.entry(new long[] { 3, 1 }, "codes must be sorted and unique: 1 follows 3"),
				Map.entry(new long[] { 1, 1 }, "codes must be sorted and unique: 1 follows 1"),
				Map.entry(new long[] { n }, "code " + n + outside),
				Map.entry(new long[] { n - 1, 0 }, "codes must be sorted and unique: 0 follows " + (n - 1)),
				Map.entry(new long[] { -1 }, "codes must not be negative: -1"),
				Map.entry(new long[] { 0, n }, "code " + n + outside),
				Map.entry(new long[] { n + 7 }, "code " + (n + 7) + outside),
				Map.entry(new long[] { 1L << 32 }, "code 4294967296" + outside),
				Map.entry(new long[] { 0, (1L << 32) + 1 }, "code 4294967297" + outside),
				Map.entry(new long[] { Long.MAX_VALUE }, "code " + Long.MAX_VALUE + outside))) {
			long[] codes = refusal.getKey();
			String tag = Arrays.toString(codes);
			IllegalArgumentException one = assertThrows(IllegalArgumentException.class,
					() -> dict.filterCodes(gt, codes), tag);
			IllegalArgumentException all = assertThrows(IllegalArgumentException.class,
					() -> dict.filterCodesAll(List.of(gt, lt), codes), tag);
			assertEquals("Invalid input: " + refusal.getValue(), one.getMessage(), tag);
			assertEquals(one.getMessage(), all.getMessage(), tag);
		}
		IllegalArgumentException negative = assertThrows(IllegalArgumentException.class,
				() -> dict.filterCodes(gt, new long[] { 0, -2 }));
		assertEquals("Invalid input: codes must not be negative: -2", negative.getMessage());
		assertEquals("Invalid input: filterCodesAll needs at least one predicate",
				assertThrows(IllegalArgumentException.class, () -> dict.filterCodesAll(List.of(), every))
						.getMessage());
		// Half a surrogate pair, which would cross as another text: refused, as Python's binding refuses it.
		for (TermPredicate half : List.of(TermPredicate.of("contains", "\"\uD83D\""), TermPredicate.of("regex", "\uDE00"))) {
			String refusal = "the argument of " + half.kind() + " has an unpaired surrogate";
			assertEquals(refusal, assertThrows(IllegalArgumentException.class, () -> dict.filterCodes(half, every),
					half.kind()).getMessage());
			assertEquals(refusal, assertThrows(IllegalArgumentException.class,
					() -> dict.filterCodesAll(List.of(gt, half), every), half.kind()).getMessage());
		}
		assertThrows(NullPointerException.class, () -> dict.filterCodes(null, every));
		assertThrows(NullPointerException.class, () -> dict.filterCodes(gt, null));
		assertThrows(NullPointerException.class, () -> dict.filterCodesAll(null, every));
		assertThrows(NullPointerException.class, () -> dict.filterCodesAll(Arrays.asList(gt, null), every));
		assertThrows(NullPointerException.class, () -> dict.filterCodesAll(List.of(gt), null));
		TermDictionary.Filtered none = dict.filterCodesAll(List.of(gt, lt), new long[0]);
		assertEquals(0, none.passed().length);
		assertEquals(0, none.undecided().length);
		store.close();
		assertThrows(IllegalStateException.class, () -> dict.filterCodes(gt, every));
	}
}
