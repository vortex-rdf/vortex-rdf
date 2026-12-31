package org.vortexrdf;

import java.nio.charset.StandardCharsets;
import java.util.List;
import java.util.Locale;
import java.util.Objects;

/**
 * The terms of a store of the {@code dictionary} layout, by code: the translation between a term's N-Triples
 * spelling and the integer the store's columns hold, SPARQL conditions on terms tested over their codes
 * ({@link #filterCodes}, {@link #filterRanges}), which rank them by type ({@link #sections}), and the values of literals
 * ({@link #valuesOfCodes}, {@link #valuesOfRange}). Obtained from {@link VortexRdfStore#dictionary()}; it lives as long
 * as the store and fails with {@link IllegalStateException} after it is closed. A file store reads terms and values from
 * the mapped file on demand.
 */
public final class TermDictionary {
	/**
	 * The fewest codes {@link #decodeMany(long[])} sends as a packed chunk; fewer cross a string apiece, which costs
	 * less than a chunk's fixed cost below about ten codes.
	 */
	static final int CHUNKED_CODES = 10;

	private final VortexRdfStore store;

	TermDictionary(VortexRdfStore store) {
		this.store = store;
	}

	/** {@return the number of terms; codes are {@code 0} to {@code size() - 1}} */
	public long size() {
		return store.callLong(Native::termCount);
	}

	/**
	 * {@return the code of a term, or {@link VortexRdfStore#ABSENT} when the dictionary lacks it} {@code ABSENT} matches
	 * nothing, so the answer can go into a probe as it is. The spelling is tolerated: an IRI with or without angle
	 * brackets, a literal with an explicit {@code xsd:string} type or an upper-case language tag, and the default graph
	 * as {@code ""} all resolve to the stored form's code.
	 *
	 * @param term the term's N-Triples spelling
	 */
	public long encode(String term) {
		Objects.requireNonNull(term, "term");
		byte[] utf8 = hasUtf8(term) ? term.getBytes(StandardCharsets.UTF_8) : null;
		return store.callLong(h -> utf8 == null ? VortexRdfStore.ABSENT : Native.encode(h, utf8));
	}

	/**
	 * {@return whether a text has a UTF-8 form} One with an unpaired surrogate has none, so no store holds such a term,
	 * and it must not cross: both {@code getBytes} and JNI's strings put other characters in the surrogate's place,
	 * which spell another term.
	 */
	static boolean hasUtf8(String text) {
		for (int i = 0, point; i < text.length(); i += Character.charCount(point)) {
			point = text.codePointAt(i);
			if (point >= Character.MIN_SURROGATE && point <= Character.MAX_SURROGATE) {
				return false;
			}
		}
		return true;
	}

	/**
	 * {@return the N-Triples spelling of a code; {@code null} for a code outside the dictionary}
	 *
	 * @param code the term's code
	 */
	public String decode(long code) {
		byte[] utf8 = store.call(h -> Native.decode(h, code));
		return utf8 == null ? null : new String(utf8, StandardCharsets.UTF_8);
	}

	/**
	 * {@link #decode} of each code, in order, for codes in any order and with repeats.
	 *
	 * @param codes the codes to decode
	 * @return each code's N-Triples spelling at the code's index; {@code null} for a code outside the dictionary
	 */
	public String[] decodeMany(long[] codes) {
		Objects.requireNonNull(codes, "codes");
		return decodeMany(codes, Payload.CHUNK_ROWS, Payload.CHUNK_BYTES, Payload.LARGE_TERM);
	}

	/**
	 * {@link #decodeMany(long[])} in native calls of at most {@code sliceCodes} codes and {@code chunkBytes} bytes of
	 * terms, terms over {@code largeTerm} bytes crossing on their own; tests set them small to cut every chunk.
	 */
	String[] decodeMany(long[] codes, int sliceCodes, int chunkBytes, int largeTerm) {
		if (sliceCodes < 1) {
			throw new IllegalArgumentException("sliceCodes < 1");
		}
		return store.call(h -> {
			if (codes.length < CHUNKED_CODES) {
				return Native.decodeStrings(h, codes);
			}
			String[] terms = new String[codes.length];
			int slice = sliceCodes;
			for (int from = 0; from < codes.length;) {
				Object[] payload = Native.decodeMany(h, codes, from, Math.min(slice, codes.length - from), chunkBytes,
						largeTerm);
				from += Payload.fill(payload, terms, from);
				slice = Payload.nextSlice(payload, sliceCodes);
			}
			return terms;
		});
	}

	/**
	 * {@return the candidates a term predicate passes and those it leaves undecided} A candidate in neither fails. A
	 * verdict is made natively only where it is certain (docs/matching.md, §15.4); a candidate the native rules may read
	 * differently from an engine is undecided, for the caller to test itself. An engine keeps the passed codes (as a
	 * {@link Probe#keep}), tests the undecided ones and drops the rest. One native call, which reads only the terms
	 * the kinds' code ranges ({@link #ranges}) leave open.
	 *
	 * @param predicate the predicate; an unknown kind, an argument the kind cannot read and an option it does not take
	 *     raise {@link IllegalArgumentException}
	 * @param candidates the codes to test: sorted, unique and inside the dictionary, else
	 *     {@link IllegalArgumentException}
	 */
	public Filtered filterCodes(TermPredicate predicate, long[] candidates) {
		Objects.requireNonNull(predicate, "predicate");
		return filter(List.of(predicate), candidates);
	}

	/**
	 * {@return the candidates a conjunction of term predicates passes and those it leaves undecided} As
	 * {@link #filterCodes} answers one predicate, {@code A && B && ...} in SPARQL's three-valued logic: a candidate
	 * fails when a member fails it, else is undecided when a member leaves it undecided, else passes. One native call,
	 * which reads a candidate the members' kinds leave open once for all of them, so the two bounds of a range such as
	 * {@code ?x > 5 && ?x < 10} read it once, where a {@code filterCodes} call per bound reads it twice.
	 *
	 * @param predicates the members, at least one, else {@link IllegalArgumentException}; none null, each as
	 *     {@link #filterCodes} takes it
	 * @param candidates the codes to test, as {@link #filterCodes} takes them
	 */
	public Filtered filterCodesAll(List<TermPredicate> predicates, long[] candidates) {
		Objects.requireNonNull(predicates, "predicates");
		return filter(predicates, candidates);
	}

	/** {@code predicates} over {@code candidates} in one native call: one member bare, several as their conjunction. */
	private Filtered filter(List<TermPredicate> predicates, long[] candidates) {
		Objects.requireNonNull(candidates, "candidates");
		Members members = Members.of(predicates);
		Object[] answer = store.call(h -> Native.filterCodes(h, members.texts(), members.asStr(), candidates));
		return new Filtered((long[]) answer[0], (long[]) answer[1]);
	}

	/**
	 * The members of a predicate as they cross: each its four strings (kind, argument, flags and case, {@code null} for
	 * none) and its {@code asStr}.
	 */
	private record Members(String[] texts, boolean[] asStr) {
		static Members of(List<TermPredicate> predicates) {
			TermPredicate[] members = predicates.toArray(new TermPredicate[0]);
			String[] texts = new String[4 * members.length];
			boolean[] asStr = new boolean[members.length];
			for (int i = 0; i < members.length; i++) {
				TermPredicate member = Objects.requireNonNull(members[i], "predicates holds a null");
				if (!hasUtf8(member.arg())) {
					throw new IllegalArgumentException("the argument of " + member.kind() + " has an unpaired surrogate");
				}
				texts[4 * i] = member.kind();
				texts[4 * i + 1] = member.arg();
				texts[4 * i + 2] = member.flags();
				texts[4 * i + 3] = member.caseMap() == null ? null : member.caseMap().name().toLowerCase(Locale.ROOT);
				asStr[i] = member.asStr();
			}
			return new Members(texts, asStr);
		}
	}

	/**
	 * The answer of {@link #filterCodes} and {@link #filterCodesAll}: the candidates the predicate passes and those it
	 * leaves undecided, each ascending. A candidate in neither fails. Each array is the caller's: the answer keeps no
	 * other copy.
	 */
	public static final class Filtered {
		private final long[] passed;
		private final long[] undecided;

		private Filtered(long[] passed, long[] undecided) {
			this.passed = passed;
			this.undecided = undecided;
		}

		/** {@return the candidates the predicate passes, ascending} */
		public long[] passed() {
			return passed;
		}

		/** {@return the candidates the predicate leaves undecided, ascending: the caller tests them itself} */
		public long[] undecided() {
			return undecided;
		}
	}

	/**
	 * {@return the code ranges a term predicate passes and those it leaves undecided, over the whole dictionary} A code
	 * in neither fails. The order of the codes decides them, by type and then by value, with no candidate listed: a
	 * comparison of numbers passes a range of each numeric datatype it reaches, one of dates a range of dates. An engine
	 * keeps the passed ranges as they are ({@link Probe#keepRanges}). An undecided code is one whose term or value has to
	 * be read, or that an engine must judge: an engine tests those its rows hold with {@link #filterCodes}, and the ones
	 * that call leaves undecided itself. One native call.
	 *
	 * @param predicate the predicate, as {@link #filterCodes} takes it
	 */
	public FilteredRanges filterRanges(TermPredicate predicate) {
		Objects.requireNonNull(predicate, "predicate");
		return filterRanges(List.of(predicate));
	}

	/**
	 * {@return the code ranges a conjunction of term predicates passes and those it leaves undecided, over the whole
	 * dictionary} As {@link #filterRanges} answers one predicate, the members combined as {@link #filterCodesAll}
	 * combines them. One native call.
	 *
	 * @param predicates the members, at least one, else {@link IllegalArgumentException}; none null, each as
	 *     {@link #filterCodes} takes it
	 */
	public FilteredRanges filterRangesAll(List<TermPredicate> predicates) {
		Objects.requireNonNull(predicates, "predicates");
		return filterRanges(predicates);
	}

	/** {@code predicates} over every code in one native call: one member bare, several as their conjunction. */
	private FilteredRanges filterRanges(List<TermPredicate> predicates) {
		Members members = Members.of(predicates);
		Object[] answer = store.call(h -> Native.filterRanges(h, members.texts(), members.asStr()));
		return new FilteredRanges(CodeRange.listOf((long[]) answer[0]), CodeRange.listOf((long[]) answer[1]));
	}

	/**
	 * The answer of {@link #filterRanges} and {@link #filterRangesAll}: the code ranges the predicate passes and those it
	 * leaves undecided, each list ascending, its ranges apart, and unmodifiable. A code in neither fails.
	 */
	public static final class FilteredRanges {
		private final List<CodeRange> passed;
		private final List<CodeRange> undecided;

		private FilteredRanges(List<CodeRange> passed, List<CodeRange> undecided) {
			this.passed = passed;
			this.undecided = undecided;
		}

		/** {@return the ranges whose every code the predicate passes, ascending: what {@link Probe#keepRanges} takes} */
		public List<CodeRange> passed() {
			return passed;
		}

		/** {@return the ranges whose codes the predicate leaves undecided, ascending: the caller tests those it holds} */
		public List<CodeRange> undecided() {
			return undecided;
		}
	}

	/**
	 * {@return the dictionary's type sections} Codes rank the terms by type, so each term class, language tag and
	 * datatype is a range of codes. The sections are copied out in one native call; the lookups of the answer call the
	 * store.
	 */
	public TypeSections sections() {
		return new TypeSections(store, TypeSections.read(store.call(Native::sections)));
	}

	/**
	 * {@return the values a column holds for a list of codes, a row a code in the list's order} The codes may come in any
	 * order and repeat. A row is null where its code has no value in the column: a code in a section's tail, a code in a
	 * section of another column or of none, and every code for a column the dictionary does not hold. No term is decoded.
	 * Equal values keep separate codes (the integers {@code "10"} and {@code "010"}, one instant in two timezones), so a
	 * read by code is exact per term. One native call. An array holds the rows, so a {@link ValueColumn#DECIMAL} read,
	 * whose array holds two {@code long}s a row, has at most 1073741823 rows; a longer list is read in parts.
	 *
	 * @param column the column to read: the one {@link TypeSection#column} names for a section, or
	 *     {@link ValueColumn#TZ_OFFSET}
	 * @param codes the codes to read
	 * @throws IllegalArgumentException if a code is negative or outside the dictionary, or if the read has more rows than
	 *     an array holds, which is refused before anything is read
	 */
	public CodeValues valuesOfCodes(ValueColumn column, long[] codes) {
		Objects.requireNonNull(column, "column");
		Objects.requireNonNull(codes, "codes");
		CodeValues.checkRows(column, codes.length);
		return CodeValues.read(column, store.call(h -> Native.valuesOfCodes(h, column.spelling(), codes)));
	}

	/**
	 * {@return the values a column holds for a range of codes, a row for every code, ascending} The rows are those
	 * {@link #valuesOfCodes} answers for the range's codes, null rows included. Inside a section's
	 * {@link TypeSection#valued} range every row of the section's column is set and none descends, so a caller can search
	 * it, but in a section of dates with a timezone: their days may descend, and what ascends is the first moment,
	 * {@code date * 1440 - tz_offset} in minutes. One native call. An array holds the rows, so a read has at most
	 * {@link Integer#MAX_VALUE} of them, or 1073741823 of {@link ValueColumn#DECIMAL}, whose array holds two
	 * {@code long}s a row; a longer range is read in parts.
	 *
	 * @param column the column to read, as {@link #valuesOfCodes} takes it
	 * @param codes the codes to read; an empty range inside the dictionary, or at its end, has no row
	 * @throws IllegalArgumentException if the range ends before it starts or reaches outside the dictionary, or if it has
	 *     more codes than an array holds rows, which is refused before anything is read
	 */
	public CodeValues valuesOfRange(ValueColumn column, CodeRange codes) {
		Objects.requireNonNull(column, "column");
		Objects.requireNonNull(codes, "codes");
		CodeValues.checkRows(column, codes.end() - codes.start());
		return CodeValues.read(column,
				store.call(h -> Native.valuesOfRange(h, column.spelling(), codes.start(), codes.end())));
	}

	/** {@return the code ranges of the term kinds} Terms of a kind are contiguous, so a code's kind is a range check. */
	public Ranges ranges() {
		return new Ranges(store.call(Native::ranges));
	}

	/** The code ranges of the term kinds, and the default graph's code. */
	public static final class Ranges {
		private final long defaultGraph;
		private final CodeRange literals;
		private final CodeRange iris;
		private final CodeRange blanks;

		/** From the native layout {@code {defaultGraph or ABSENT, literals, iris, blanks}}, each range start then end. */
		private Ranges(long[] r) {
			defaultGraph = r[0];
			literals = new CodeRange(r[1], r[2]);
			iris = new CodeRange(r[3], r[4]);
			blanks = new CodeRange(r[5], r[6]);
		}

		/**
		 * {@return the code of {@code ""}, the default graph's name, or {@link VortexRdfStore#ABSENT} when it is not a
		 * term}
		 */
		public long defaultGraph() {
			return defaultGraph;
		}

		/** {@return the literals' codes} */
		public CodeRange literals() {
			return literals;
		}

		/** {@return the IRIs' codes} */
		public CodeRange iris() {
			return iris;
		}

		/** {@return the blank nodes' codes} */
		public CodeRange blanks() {
			return blanks;
		}
	}

	/** The codes {@code start} (inclusive) to {@code end} (exclusive). A value: two of the same ends are equal. */
	public static final class CodeRange {
		private final long start;
		private final long end;

		private CodeRange(long start, long end) {
			this.start = start;
			this.end = end;
		}

		/**
		 * {@return the range of the codes {@code start} (inclusive) to {@code end} (exclusive)} One whose end is not past
		 * its start holds no code.
		 *
		 * @param start the first code, not negative
		 * @param end one past the last code, not negative
		 * @throws IllegalArgumentException if {@code start} or {@code end} is negative
		 */
		public static CodeRange of(long start, long end) {
			if (start < 0 || end < 0) {
				throw new IllegalArgumentException("a range's codes must not be negative: " + start + ", " + end);
			}
			return new CodeRange(start, end);
		}

		/** {@return the ranges of {@code ends}, each its start then its end, in their order; unmodifiable} */
		static List<CodeRange> listOf(long[] ends) {
			if (ends.length % 2 != 0) {
				throw new VortexException("ranges of " + ends.length + " ends, not a start and an end each");
			}
			CodeRange[] ranges = new CodeRange[ends.length / 2];
			for (int i = 0; i < ranges.length; i++) {
				ranges[i] = new CodeRange(ends[2 * i], ends[2 * i + 1]);
			}
			return List.of(ranges);
		}

		/** {@return the first code} */
		public long start() {
			return start;
		}

		/** {@return one past the last code} */
		public long end() {
			return end;
		}

		/**
		 * {@return whether {@code code} is in the range}
		 *
		 * @param code the code to check
		 */
		public boolean contains(long code) {
			return start <= code && code < end;
		}

		/** {@return whether {@code other} is a range of the same start and end} */
		@Override
		public boolean equals(Object other) {
			return other instanceof CodeRange range && start == range.start && end == range.end;
		}

		@Override
		public int hashCode() {
			return 31 * Long.hashCode(start) + Long.hashCode(end);
		}

		/** {@return the range as {@code [start, end)}} */
		@Override
		public String toString() {
			return "[" + start + ", " + end + ")";
		}
	}
}
